package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Mic92/niks3/server/pg"
	pgx "github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/klauspost/compress/zstd"
	"github.com/minio/minio-go/v7"
	"golang.org/x/sync/errgroup"
)

const (
	maxSignedURLDuration = time.Duration(5) * time.Hour
)

// optionalSize maps a reported size to a nullable column; nil stays NULL and is
// excluded from byte totals.
func optionalSize(size *uint64) pgtype.Int8 {
	// A size beyond int64 cannot be stored in the BIGINT column; treat it as
	// unknown rather than wrapping around.
	if size == nil || *size > math.MaxInt64 {
		return pgtype.Int8{}
	}

	return pgtype.Int8{Int64: int64(*size), Valid: true}
}

type PendingObject struct {
	Type          string               `json:"type"`                     // Object type (narinfo, listing, build_log, realisation, nar)
	PresignedURL  string               `json:"presigned_url,omitempty"`  // For small files (listing, build_log, realisation)
	MultipartInfo *MultipartUploadInfo `json:"multipart_info,omitempty"` // For large files (nar)
}

type PendingClosureResponse struct {
	ID             string                   `json:"id"`
	StartedAt      time.Time                `json:"started_at"`
	PendingObjects map[string]PendingObject `json:"pending_objects"`
}

type PendingClosure struct {
	id             int64
	startedAt      time.Time
	pendingObjects []pg.InsertPendingObjectsParams // objects the client must upload
}

func rollbackOnError(ctx context.Context, tx *pgx.Tx, err *error, committed *bool) {
	if p := recover(); p != nil && !*committed {
		if rbErr := (*tx).Rollback(ctx); rbErr != nil {
			slog.Error("failed to rollback transaction", "error", rbErr)
		}

		panic(p) // re-throw after Rollback
	} else if *err != nil && !*committed {
		if rbErr := (*tx).Rollback(ctx); rbErr != nil {
			slog.Error("failed to rollback transaction", "error", rbErr)
		}
	}
}

// checkS3ObjectsExist checks which of the given object keys exist in S3 using a worker pool.
// Returns a map of keys that are missing from S3 and any S3 error encountered.
// If an S3 error occurs, returns immediately with partial results.
func (s *Service) checkS3ObjectsExist(ctx context.Context, objectKeys []string) (map[string]bool, error) {
	if len(objectKeys) == 0 {
		return make(map[string]bool), nil
	}

	missingObjects := make(map[string]bool)
	var mu sync.Mutex

	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(s.S3Concurrency)

	for _, key := range objectKeys {
		g.Go(func() error {
			if err := s.S3RateLimiter.Wait(ctx); err != nil {
				return fmt.Errorf("rate limiter: %w", err)
			}

			_, err := s.MinioClient.StatObject(ctx, s.Bucket, key, minio.StatObjectOptions{})
			if err != nil {
				if isRateLimitError(err) {
					s.S3RateLimiter.RecordThrottle()
				}

				errResp := minio.ToErrorResponse(err)
				if errResp.Code == minio.NoSuchKey {
					mu.Lock()
					missingObjects[key] = true
					mu.Unlock()
					s.S3RateLimiter.RecordSuccess()

					return nil
				}
				// Return error to cancel the group
				return fmt.Errorf("failed to check S3 object %q: %w", key, err)
			}

			s.S3RateLimiter.RecordSuccess()

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return missingObjects, fmt.Errorf("check S3 objects: %w", err)
	}

	for key := range missingObjects {
		slog.Info("Object in database but missing from S3", "key", key)
	}

	return missingObjects, nil
}

func createPendingClosureInner(
	ctx context.Context,
	pool *pgxpool.Pool,
	closureKey string,
	roots []string,
	objectsMap map[string]objectWithRefs,
	s *Service,
	verifyS3 bool,
) (*PendingClosure, error) {
	pendingClosure, recorded, err := insertPendingClosure(ctx, pool, closureKey, roots, objectsMap, verifyS3)
	if err != nil {
		return nil, err
	}

	uploadObjects, err := s.objectsToUpload(ctx, pool, pendingClosure.ID, recorded, objectsMap, verifyS3)
	if err != nil {
		// The client gets no response and never commits, so drop the rows.
		if delErr := pg.New(pool).DeletePendingClosure(context.WithoutCancel(ctx), pendingClosure.ID); delErr != nil {
			slog.Warn("failed to drop pending closure after error", "id", pendingClosure.ID, "error", delErr)
		}

		return nil, err
	}

	return &PendingClosure{
		id:             pendingClosure.ID,
		startedAt:      pendingClosure.StartedAt.Time,
		pendingObjects: uploadObjects,
	}, nil
}

// insertPendingClosure records the closure and its objects that are not live,
// or every object, and returns those rows.
func insertPendingClosure(
	ctx context.Context,
	pool *pgxpool.Pool,
	closureKey string,
	roots []string,
	objectsMap map[string]objectWithRefs,
	everyObject bool,
) (pg.PendingClosure, []pg.InsertPendingObjectsParams, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return pg.PendingClosure{}, nil, fmt.Errorf("failed to start transaction: %w", err)
	}

	committed := false

	// Assign errors to err, don't shadow it, or the rollback is skipped.
	defer rollbackOnError(ctx, &tx, &err, &committed)

	queries := pg.New(tx)

	if err = queries.JoinRecordingPushes(ctx, recordingPushesLockKey); err != nil {
		return pg.PendingClosure{}, nil, fmt.Errorf("failed to join recording pushes: %w", err)
	}

	var pendingClosure pg.PendingClosure

	if roots != nil {
		pendingClosure, err = queries.InsertPush(ctx, pg.InsertPushParams{Key: closureKey, Roots: roots})
	} else {
		pendingClosure, err = queries.InsertPendingClosure(ctx, closureKey)
	}

	if err != nil {
		return pg.PendingClosure{}, nil, fmt.Errorf("failed to insert pending closure: %w", err)
	}

	type object struct {
		Key  string   `json:"key"`
		Refs []string `json:"refs"`
		Size *int64   `json:"size"`
	}

	objects := make([]object, 0, len(objectsMap))
	for key, obj := range objectsMap {
		row := object{Key: key, Refs: append([]string{}, obj.Refs...)}
		if size := optionalSize(obj.NarSize); size.Valid {
			row.Size = &size.Int64
		}

		objects = append(objects, row)
	}

	var encoded []byte

	if encoded, err = json.Marshal(objects); err != nil {
		return pg.PendingClosure{}, nil, fmt.Errorf("failed to encode objects: %w", err)
	}

	var keys []string

	keys, err = queries.RecordPendingObjects(ctx, pg.RecordPendingObjectsParams{
		PendingClosureID: pendingClosure.ID,
		Objects:          encoded,
		EveryObject:      everyObject,
	})
	if err != nil {
		return pg.PendingClosure{}, nil, fmt.Errorf("failed to record pending objects: %w", err)
	}

	recorded := make([]pg.InsertPendingObjectsParams, 0, len(keys))
	for _, key := range keys {
		obj := objectsMap[key]
		recorded = append(recorded, pg.InsertPendingObjectsParams{PendingClosureID: pendingClosure.ID, Key: key, Refs: obj.Refs, Size: optionalSize(obj.NarSize)})
	}

	if err = tx.Commit(ctx); err != nil {
		return pg.PendingClosure{}, nil, fmt.Errorf("failed to commit transaction: %w", err)
	}

	committed = true

	return pendingClosure, recorded, nil
}

// objectsToUpload returns the recorded rows the client must upload: objects
// that are not live and, with verifyS3, objects whose file or NAR S3 has lost.
func (s *Service) objectsToUpload(
	ctx context.Context,
	pool *pgxpool.Pool,
	pushID int64,
	recorded []pg.InsertPendingObjectsParams,
	objectsMap map[string]objectWithRefs,
	verifyS3 bool,
) ([]pg.InsertPendingObjectsParams, error) {
	keys := make([]string, 0, len(recorded))
	for _, row := range recorded {
		keys = append(keys, row.Key)
	}

	// No transaction: S3 round trips must not hold a pool connection.
	existingObjects, err := pg.New(pool).GetExistingObjects(ctx, keys)
	if err != nil {
		return nil, fmt.Errorf("failed to get existing objects: %w", err)
	}

	// Tombstoned objects count as absent: GC may have removed them from S3.
	present := make(map[string]bool, len(existingObjects))

	for _, existingObject := range existingObjects {
		if !existingObject.DeletedAt.Valid {
			present[existingObject.Key] = true
		}
	}

	if verifyS3 {
		if err := s.dropMissingFromS3(ctx, present); err != nil {
			return nil, err
		}

		lostNars, kept, err := s.dropStaleNarinfos(ctx, present, existingObjects, objectsMap)
		if err != nil {
			return nil, err
		}

		if err := s.markLost(ctx, pool, pushID, existingObjects, present, lostNars, kept); err != nil {
			return nil, err
		}
	}

	uploadObjects := make([]pg.InsertPendingObjectsParams, 0, len(recorded))

	for _, row := range recorded {
		if !present[row.Key] {
			uploadObjects = append(uploadObjects, row)
		}
	}

	return uploadObjects, nil
}

// markLost tombstones the rows of what a verifying push asks to upload
// again: the files S3 lost, the narinfos that refer to a NAR S3 lost, with
// their listings, and the rows of those NARs. Like a row GC marked, a
// tombstoned row is absent: a later push uploads it again, a claim of its
// narinfo key is won rather than answered as published, and the commit or
// the registration of an upload sets its refs to those of the push, keeping
// its old ones but NARs, such as a build log the push does not have. A row
// read tombstoned is left: the push did not ask S3 for it, and another push
// may have uploaded it since. A row the push read is tombstoned only while
// it still has the refs read. One that was committed again with the same
// refs, as the same build, is tombstoned all the same: the push then wins
// its narinfo, and the claim deletes the narinfo file published meanwhile.
// A row another push holds a pending row for, refers to from one, or has as
// a root is left, as the mark leaves it: that push may commit it without an
// upload, and its commit needs it live. The recording lock is held
// meanwhile, so that every pending row a push recorded is seen and a push
// that records later reads the tombstone. A pending row a claim adds for a
// claimed NAR is not recorded under that lock.
//
// A kept narinfo, whose file names a NAR S3 has, loses the NARs S3 lost
// from its refs, so that no later push checks them again. Its file is read
// again under the lock: any push that could upload it since holds a pending
// row for it, and the row is then left.
func (s *Service) markLost(
	ctx context.Context,
	pool *pgxpool.Pool,
	pushID int64,
	existingObjects []pg.GetExistingObjectsRow,
	present map[string]bool,
	lostNars []string,
	kept map[string]string,
) error {
	type object struct {
		Key   string   `json:"key"`
		Refs  []string `json:"refs"`
		Unref []string `json:"unref,omitempty"`
	}

	lost := make([]object, 0, len(lostNars))

	for _, obj := range existingObjects {
		if !obj.DeletedAt.Valid && !present[obj.Key] {
			lost = append(lost, object{Key: obj.Key, Refs: obj.Refs})
		}
	}

	for _, nar := range lostNars {
		lost = append(lost, object{Key: nar})
	}

	if len(lost) == 0 {
		return nil
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to start transaction: %w", err)
	}

	defer func() { _ = tx.Rollback(ctx) }()

	queries := pg.New(tx)

	if err := queries.AwaitRecordingPushes(ctx, recordingPushesLockKey); err != nil {
		return fmt.Errorf("failed to wait for recording pushes: %w", err)
	}

	for _, obj := range existingObjects {
		served, ok := kept[obj.Key]
		if !ok {
			continue
		}

		again, err := s.servedNar(ctx, obj.Key)
		if err != nil {
			return err
		}

		if again == served {
			unref := slices.DeleteFunc(slices.Clone(obj.Refs), func(ref string) bool { return !slices.Contains(lostNars, ref) })
			lost = append(lost, object{Key: obj.Key, Refs: obj.Refs, Unref: unref})
		}
	}

	encoded, err := json.Marshal(lost)
	if err != nil {
		return fmt.Errorf("failed to encode objects S3 lost: %w", err)
	}

	if err := queries.MarkLostObjects(ctx, pg.MarkLostObjectsParams{Objects: encoded, PushID: pushID}); err != nil {
		return fmt.Errorf("failed to mark objects S3 lost: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}

	return nil
}

// dropStaleNarinfos marks for re-upload narinfos (and their listings) that may point
// at a NAR S3 has lost. The database records every NAR ever pushed for a
// store path in the narinfo's refs, but the narinfo in S3 names only one of
// them. So a narinfo with a lost NAR in its refs is read, and is stale unless
// it names a NAR S3 still has or this push carries; one that cannot be read
// is stale. NARs carried by this push are skipped because they will be in S3
// again afterwards. It returns the NARs S3 has lost, and the narinfos left
// as their files name a NAR S3 has, with that NAR.
func (s *Service) dropStaleNarinfos(
	ctx context.Context,
	present map[string]bool,
	existingObjects []pg.GetExistingObjectsRow,
	objectsMap map[string]objectWithRefs,
) ([]string, map[string]string, error) {
	narsByNarinfo := make(map[string][]string)

	var nars []string

	for _, obj := range existingObjects {
		if obj.DeletedAt.Valid || objectsMap[obj.Key].Type != objectTypeNarinfo {
			continue
		}

		for _, ref := range obj.Refs {
			if _, pushed := objectsMap[ref]; !pushed && narRe.MatchString(ref) {
				narsByNarinfo[obj.Key] = append(narsByNarinfo[obj.Key], ref)
				nars = append(nars, ref)
			}
		}
	}

	if len(nars) == 0 {
		return nil, nil, nil
	}

	missing, err := s.checkS3ObjectsExist(ctx, nars)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to verify recorded NARs in S3: %w", err)
	}

	kept := make(map[string]string)

	for narinfo, refs := range narsByNarinfo {
		if !slices.ContainsFunc(refs, func(nar string) bool { return missing[nar] }) {
			continue
		}

		if present[narinfo] {
			served, err := s.servedNar(ctx, narinfo)
			if err != nil {
				return nil, nil, err
			}

			if slices.Contains(refs, served) && !missing[served] {
				kept[narinfo] = served

				continue
			}

			if _, pushed := objectsMap[served]; pushed && narRe.MatchString(served) {
				continue
			}
		}

		slog.Warn("Narinfo references a NAR missing from S3, will re-upload", "narinfo", narinfo)
		delete(present, narinfo)

		for _, ref := range objectsMap[narinfo].Refs {
			if objectsMap[ref].Type == objectTypeListing {
				delete(present, ref)
			}
		}
	}

	return slices.Collect(maps.Keys(missing)), kept, nil
}

// servedNar returns the URL a narinfo in S3 names, or "" if S3 has no such
// file, or it is larger than maxNarinfoSize as stored or decoded, as the
// proxy refuses to decode it, cannot be decoded, or names no URL. Any other
// S3 error fails the push.
func (s *Service) servedNar(ctx context.Context, key string) (string, error) {
	if err := s.S3RateLimiter.Wait(ctx); err != nil {
		return "", fmt.Errorf("rate limiter: %w", err)
	}

	var (
		info minio.ObjectInfo
		raw  []byte
	)

	obj, err := s.MinioClient.GetObject(ctx, s.Bucket, key, minio.GetObjectOptions{})
	if err == nil {
		defer func() { _ = obj.Close() }()

		info, err = obj.Stat()
	}

	if err == nil {
		raw, err = io.ReadAll(io.LimitReader(obj, maxNarinfoSize+1))
	}

	if err != nil {
		if isRateLimitError(err) {
			s.S3RateLimiter.RecordThrottle()
		}

		if minio.ToErrorResponse(err).Code == minio.NoSuchKey {
			s.S3RateLimiter.RecordSuccess()

			return "", nil
		}

		return "", fmt.Errorf("failed to read narinfo %q: %w", key, err)
	}

	s.S3RateLimiter.RecordSuccess()

	if len(raw) > maxNarinfoSize {
		return "", nil
	}

	plain := raw

	if strings.EqualFold(objectContentEncoding(&info), "zstd") {
		decoder, ok := zstdDecoderPool.Get().(*zstd.Decoder)
		if !ok {
			return "", errors.New("invalid decoder type from pool")
		}

		defer zstdDecoderPool.Put(decoder)

		// The file is read whole, so an error here is the file's.
		if decoder.Reset(bytes.NewReader(raw)) != nil {
			return "", nil
		}

		defer func() { _ = decoder.Reset(nil) }()

		if plain, err = io.ReadAll(io.LimitReader(decoder, maxNarinfoSize+1)); err != nil {
			return "", nil
		}
	}

	if len(plain) > maxNarinfoSize {
		return "", nil
	}

	for line := range strings.Lines(string(plain)) {
		if url, found := strings.CutPrefix(strings.TrimSpace(line), "URL: "); found {
			return url, nil
		}
	}

	return "", nil
}

// dropMissingFromS3 removes from present the keys S3 does not have.
func (s *Service) dropMissingFromS3(ctx context.Context, present map[string]bool) error {
	if len(present) == 0 {
		return nil
	}

	keys := make([]string, 0, len(present))
	for key := range present {
		keys = append(keys, key)
	}

	missing, err := s.checkS3ObjectsExist(ctx, keys)
	if err != nil {
		return fmt.Errorf("failed to verify objects in S3: %w", err)
	}

	if len(missing) > 0 {
		slog.Warn("Found objects in DB but missing from S3, will re-upload", "count", len(missing))
	}

	for key := range missing {
		delete(present, key)
	}

	return nil
}

// createPendingObjects generates presigned URLs or multipart upload info for pending objects.
// Presigned URLs are generated synchronously (no network call, just local signing).
// Multipart uploads are parallelized since they require S3 network calls.
func (s *Service) createPendingObjects(
	ctx context.Context,
	pendingClosureID int64,
	pendingObjectsParams []pg.InsertPendingObjectsParams,
	objectsMap map[string]objectWithRefs,
	result map[string]PendingObject,
) error {
	if len(pendingObjectsParams) == 0 {
		return nil
	}

	// Collect NAR objects that need multipart uploads (require S3 calls)
	type narTask struct {
		key     string
		narSize uint64
	}

	var narTasks []narTask

	// Process non-NAR objects synchronously (presigned URLs are just local signing, no network)
	for _, pendingObject := range pendingObjectsParams {
		obj := objectsMap[pendingObject.Key]

		if obj.Type == objectTypeNar {
			var narSize uint64
			if obj.NarSize != nil {
				narSize = *obj.NarSize
			}

			// Small NARs fall through to a presigned PUT like the other small objects.
			if !useSimpleUpload(narSize) {
				narTasks = append(narTasks, narTask{key: pendingObject.Key, narSize: narSize})

				continue
			}
		}

		po, err := s.makePresignedURL(ctx, pendingObject.Key, obj.Type)
		if err != nil {
			return fmt.Errorf("failed to create presigned URL %q: %w", pendingObject.Key, err)
		}

		result[pendingObject.Key] = po
	}

	// Process NAR objects in parallel (multipart uploads require S3 network calls)
	if len(narTasks) == 0 {
		return nil
	}

	var mu sync.Mutex

	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(s.S3Concurrency)

	for _, task := range narTasks {
		g.Go(func() error {
			po, err := s.createMultipartUpload(ctx, pendingClosureID, task.key, task.narSize)
			if err != nil {
				return fmt.Errorf("failed to create multipart upload %q: %w", task.key, err)
			}

			po.Type = objectTypeNar

			mu.Lock()
			result[task.key] = po
			mu.Unlock()

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return fmt.Errorf("create multipart uploads: %w", err)
	}

	return nil
}

func (s *Service) makePresignedURL(ctx context.Context, objectKey string, objectType string) (PendingObject, error) {
	if err := s.S3RateLimiter.Wait(ctx); err != nil {
		return PendingObject{}, fmt.Errorf("rate limiter: %w", err)
	}

	presignedURL, err := s.PresignClient.PresignedPutObject(ctx,
		s.Bucket,
		objectKey,
		maxSignedURLDuration)
	if err != nil {
		if isRateLimitError(err) {
			s.S3RateLimiter.RecordThrottle()
		}

		return PendingObject{}, fmt.Errorf("failed to create presigned URL: %w", err)
	}

	s.S3RateLimiter.RecordSuccess()

	return PendingObject{
		Type:         objectType,
		PresignedURL: presignedURL.String(),
	}, nil
}

func (s *Service) createPendingClosure(
	ctx context.Context,
	pool *pgxpool.Pool,
	closureKey string,
	roots []string,
	objectsMap map[string]objectWithRefs,
	verifyS3 bool,
) (*PendingClosureResponse, error) {
	pendingClosure, err := createPendingClosureInner(ctx, pool, closureKey, roots, objectsMap, s, verifyS3)
	if err != nil {
		return nil, err
	}

	pendingObjects := make(map[string]PendingObject, len(pendingClosure.pendingObjects))

	if err := s.createPendingObjects(ctx, pendingClosure.id, pendingClosure.pendingObjects, objectsMap, pendingObjects); err != nil {
		return nil, err
	}

	return &PendingClosureResponse{
		ID:             strconv.FormatInt(pendingClosure.id, 10),
		StartedAt:      pendingClosure.startedAt,
		PendingObjects: pendingObjects,
	}, nil
}

var errPendingClosureNotFound = errors.New("not found")

func commitPendingClosure(ctx context.Context, pool *pgxpool.Pool, pendingClosureID int64) (int64, error) {
	folded, err := pg.New(pool).CommitPendingClosure(ctx, pendingClosureID)
	if err != nil {
		msg := "Closure does not exist:"

		var pgError *pgconn.PgError

		ok := errors.As(err, &pgError)
		if ok && strings.Contains(pgError.Message, msg) {
			return 0, fmt.Errorf("failed to commit pending closure: %w", errPendingClosureNotFound)
		}

		return 0, fmt.Errorf("failed to commit pending closure: %w", err)
	}

	return folded, nil
}
