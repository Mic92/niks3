package server

import (
	"bufio"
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
	"golang.org/x/sync/semaphore"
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

		check, err := s.dropStaleNarinfos(ctx, pool, pushID, present, existingObjects, objectsMap)
		if err != nil {
			return nil, err
		}

		// What was decided is marked even when a narinfo could not be read,
		// so that the next push reads only that one again.
		if err := markLost(ctx, pool, pushID, existingObjects, present, check); err != nil {
			return nil, errors.Join(err, check.unread)
		}

		if check.unread != nil {
			return nil, check.unread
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
// A kept narinfo loses the NARs S3 lost from its refs, so that no later
// push checks them again, but only if its row is still the version read
// before its file. A push that uploads the file afterwards held a pending
// row for it then, so no version was read, or recorded one later: the mark
// of that push writes every row it asks to upload and leaves live. If that
// mark comes after this one, it finds the refs changed and leaves the row
// live, and the claim then answers the narinfo as published, so the client
// does not upload it.
func markLost(
	ctx context.Context,
	pool *pgxpool.Pool,
	pushID int64,
	existingObjects []pg.GetExistingObjectsRow,
	present map[string]bool,
	check narinfoCheck,
) error {
	type object struct {
		Key     string   `json:"key"`
		Refs    []string `json:"refs"`
		Unref   []string `json:"unref,omitempty"`
		Version string   `json:"version,omitempty"`
	}

	lost := make([]object, 0, len(check.lostNars))

	for _, obj := range existingObjects {
		if version, ok := check.kept[obj.Key]; ok {
			unref := slices.DeleteFunc(slices.Clone(obj.Refs), func(ref string) bool { return !slices.Contains(check.lostNars, ref) })
			lost = append(lost, object{Key: obj.Key, Refs: obj.Refs, Unref: unref, Version: version})
		} else if !obj.DeletedAt.Valid && !present[obj.Key] {
			lost = append(lost, object{Key: obj.Key, Refs: obj.Refs})
		}
	}

	for _, nar := range check.lostNars {
		lost = append(lost, object{Key: nar})
	}

	if len(lost) == 0 {
		return nil
	}

	encoded, err := json.Marshal(lost)
	if err != nil {
		return fmt.Errorf("failed to encode objects S3 lost: %w", err)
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

	if err := queries.MarkLostObjects(ctx, pg.MarkLostObjectsParams{Objects: encoded, PushID: pushID}); err != nil {
		return fmt.Errorf("failed to mark objects S3 lost: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}

	return nil
}

// narinfoCheck is what dropStaleNarinfos found: the NARs S3 has lost, the
// narinfos left as their files name a NAR S3 has, with the row version read
// before the file, and the error of any narinfo it could not read, which it
// left as it is.
type narinfoCheck struct {
	lostNars []string
	kept     map[string]string
	unread   error
}

// dropStaleNarinfos marks for re-upload narinfos (and their listings) that may point
// at a NAR S3 has lost. The database records every NAR ever pushed for a
// store path in the narinfo's refs, but the narinfo in S3 names only one of
// them. So a narinfo with a lost NAR in its refs is read, and is stale unless
// it names a NAR S3 still has or this push carries; one that cannot be decoded
// is stale. NARs carried by this push are skipped because they will be in S3
// again afterwards.
func (s *Service) dropStaleNarinfos(
	ctx context.Context,
	pool *pgxpool.Pool,
	pushID int64,
	present map[string]bool,
	existingObjects []pg.GetExistingObjectsRow,
	objectsMap map[string]objectWithRefs,
) (narinfoCheck, error) {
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
		return narinfoCheck{}, nil
	}

	missing, err := s.checkS3ObjectsExist(ctx, nars)
	if err != nil {
		return narinfoCheck{}, fmt.Errorf("failed to verify recorded NARs in S3: %w", err)
	}

	var toRead []string

	for narinfo, refs := range narsByNarinfo {
		if present[narinfo] && slices.ContainsFunc(refs, func(nar string) bool { return missing[nar] }) {
			toRead = append(toRead, narinfo)
		}
	}

	check := narinfoCheck{lostNars: slices.Collect(maps.Keys(missing)), kept: make(map[string]string)}
	versions := make(map[string]string, len(toRead))

	var served map[string]string

	if len(toRead) > 0 {
		// Read before the files, as markLost requires.
		rows, err := pg.New(pool).GetObjectVersions(ctx, pg.GetObjectVersionsParams{Keys: toRead, PushID: pushID})
		if err != nil {
			return narinfoCheck{}, fmt.Errorf("failed to get narinfo versions: %w", err)
		}

		for _, row := range rows {
			versions[row.Key] = row.Version
		}

		served, check.unread = s.servedNars(ctx, toRead)
	}

	for narinfo, refs := range narsByNarinfo {
		if !slices.ContainsFunc(refs, func(nar string) bool { return missing[nar] }) {
			continue
		}

		// Only a present narinfo was read. One that could not be is left.
		url, read := served[narinfo]
		if present[narinfo] && !read {
			continue
		}

		if read && slices.Contains(refs, url) && !missing[url] {
			if version, ok := versions[narinfo]; ok {
				check.kept[narinfo] = version
			}

			continue
		}

		if _, pushed := objectsMap[url]; read && pushed && narRe.MatchString(url) {
			continue
		}

		slog.Warn("Narinfo references a NAR missing from S3, will re-upload", "narinfo", narinfo)
		delete(present, narinfo)

		for _, ref := range objectsMap[narinfo].Refs {
			if objectsMap[ref].Type == objectTypeListing {
				delete(present, ref)
			}
		}
	}

	return check, nil
}

// narinfoLineSize bounds the bytes of a narinfo line servedNar holds: a
// line that names an object, whose key S3 keeps under 1024 bytes, fits.
const narinfoLineSize = 4096

// zstdMaxBlock is the largest block zstd decodes (RFC 8878, 3.1.1.2.4);
// a frame's blocks are no larger than its window either.
const zstdMaxBlock = 128 << 10

// zstdBlockState bounds what the low-memory decoder of
// github.com/klauspost/compress v1.20.5 holds for a block besides its
// history and its fixed-size tables: the block as stored, as decoded, and
// its literals, each a block and at most 33 bytes past it
// (zstd/blockdec.go:159-213, 368-439), and its sequences, as many as a
// block header can state (maxSequences, zstd/blockdec.go:52, 552), of three
// ints each (zstd/seqdec.go:23-25, zstd/blockdec.go:669-671).
const zstdBlockState = 3*(zstdMaxBlock+33) + (0x7f00+0xffff)*3*8 // ~2.6 MiB

// Fails to compile if the most a narinfo read may take from the budget of
// servedNars does not fit it, which would leave that read waiting for good.
const _ uint64 = MaxClosureRequestBody - (maxNarinfoSize + 3*zstdMaxBlock + zstdBlockState)

// narinfoWeight bounds what a decoder holds for a window: its history, the
// window and room for two of its blocks and their overrun
// (zstd/history.go:88-96), and zstdBlockState.
func narinfoWeight(window uint64) int64 {
	return int64(window + 3*min(window, zstdMaxBlock) + zstdBlockState) //nolint:gosec // window is at most maxNarinfoSize
}

// servedNars reads the narinfos in S3 as checkS3ObjectsExist checks
// objects, and returns the URL each names. A narinfo it could not read is
// left out, and its error returned.
func (s *Service) servedNars(ctx context.Context, keys []string) (map[string]string, error) {
	served := make(map[string]string, len(keys))

	var (
		mu   sync.Mutex
		errs []error
		g    errgroup.Group
	)

	g.SetLimit(s.S3Concurrency)

	// The decoders of the reads are bounded as the request body of the push
	// is: a read takes narinfoWeight of its window before it decodes.
	budget := semaphore.NewWeighted(MaxClosureRequestBody)

	for _, key := range keys {
		g.Go(func() error {
			url, err := s.servedNar(ctx, budget, key)

			mu.Lock()
			defer mu.Unlock()

			if err != nil {
				errs = append(errs, err)
			} else {
				served[key] = url
			}

			return nil
		})
	}

	_ = g.Wait()

	return served, errors.Join(errs...)
}

// s3Body remembers the first error reading an S3 object gave, so that an
// error decoding it can be told from one reading it.
type s3Body struct {
	r   io.Reader
	err error
}

func (b *s3Body) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	if err != nil && !errors.Is(err, io.EOF) && b.err == nil {
		b.err = err
	}

	return n, err //nolint:wrapcheck // passes the reader's errors on
}

// servedNar returns the URL a narinfo in S3 names, or "" if S3 has no such
// file, or it is larger than maxNarinfoSize as stored or decoded, as the
// proxy refuses to decode it, cannot be decoded, or names no URL. Any other
// S3 error fails the push. It parses the file as it streams it, so that it
// holds two line buffers and, for a compressed file, a decoder for the
// window the file asks for, whose weight it takes from budget first.
func (s *Service) servedNar(ctx context.Context, budget *semaphore.Weighted, key string) (string, error) {
	if err := s.S3RateLimiter.Wait(ctx); err != nil {
		return "", fmt.Errorf("rate limiter: %w", err)
	}

	url, unreadable, err := s.parseNarinfo(ctx, budget, key)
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

	if unreadable {
		return "", nil
	}

	return url, nil
}

// parseNarinfo returns the URL the narinfo key names, or unreadable if the
// file is too large or does not decode, or the error S3 gave.
func (s *Service) parseNarinfo(ctx context.Context, budget *semaphore.Weighted, key string) (string, bool, error) {
	obj, err := s.MinioClient.GetObject(ctx, s.Bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return "", false, err //nolint:wrapcheck // servedNar wraps it, after it reads its S3 code
	}

	defer func() { _ = obj.Close() }()

	info, err := obj.Stat()
	if err != nil {
		return "", false, err //nolint:wrapcheck // servedNar wraps it, after it reads its S3 code
	}

	if info.Size > maxNarinfoSize {
		return "", true, nil
	}

	// minio checks the size Stat gave only before each read, so a read may
	// pass it when S3 sends a longer file than it said, as an object without
	// an ETag may change in between.
	body := &s3Body{r: obj}
	limit := &io.LimitedReader{R: body, N: maxNarinfoSize + 1}
	stored := bufio.NewReaderSize(limit, narinfoLineSize)
	plain := io.Reader(stored)

	if strings.EqualFold(objectContentEncoding(&info), "zstd") {
		window, unreadable := narinfoWindow(stored)

		switch {
		case body.err != nil:
			return "", false, body.err
		case unreadable:
			return "", true, nil
		}

		held := narinfoWeight(window)
		if err := budget.Acquire(ctx, held); err != nil {
			return "", false, fmt.Errorf("narinfo budget: %w", err)
		}

		defer budget.Release(held)

		decoder, err := zstd.NewReader(stored,
			zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true), zstd.WithDecoderMaxWindow(window))
		if err != nil {
			return "", false, fmt.Errorf("zstd decoder: %w", err)
		}

		defer decoder.Close()

		plain = decoder
	}

	decoded := &io.LimitedReader{R: plain, N: maxNarinfoSize + 1}

	url, err := firstURL(bufio.NewReaderSize(decoded, narinfoLineSize))

	switch {
	case body.err != nil:
		return "", false, body.err
	case err != nil, limit.N == 0, decoded.N == 0:
		return "", true, nil
	}

	return url, false, nil
}

// narinfoWindow returns the window the first zstd frame of r asks for, or
// unreadable if r does not start with a frame header, skippable frames
// included, or asks for a window larger than a narinfo. A later frame may
// ask for no larger a window.
func narinfoWindow(r *bufio.Reader) (uint64, bool) {
	var header zstd.Header

	peeked, _ := r.Peek(zstd.HeaderMaxSize)
	if header.Decode(peeked) != nil || header.Skippable {
		return 0, true
	}

	window := header.WindowSize
	if header.SingleSegment {
		window = header.FrameContentSize
	}

	window = max(window, zstd.MinWindowSize)

	return window, window > maxNarinfoSize
}

// firstURL returns the URL the first URL line of r names, reading r to its
// end. A URL line longer than its buffer names no object, so it returns "".
func firstURL(r *bufio.Reader) (string, error) {
	url, found, midLine := "", false, false

	for {
		line, err := r.ReadSlice('\n')

		if !found && !midLine {
			if rest, ok := bytes.CutPrefix(bytes.TrimSpace(line), []byte("URL: ")); ok {
				found = true

				if !errors.Is(err, bufio.ErrBufferFull) {
					url = string(rest)
				}
			}
		}

		switch {
		case errors.Is(err, bufio.ErrBufferFull):
			midLine = true
		case errors.Is(err, io.EOF):
			return url, nil
		case err != nil:
			return "", err //nolint:wrapcheck // the caller tells S3's errors from the file's
		default:
			midLine = false
		}
	}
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
