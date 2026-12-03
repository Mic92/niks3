package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Mic92/niks3/ratelimit"
	"github.com/Mic92/niks3/server/pg"
	"github.com/Mic92/niks3/server/signing"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/minio/minio-go/v7"
)

const (
	// MaxClosureRequestBody bounds POST /api/pending_closures.
	// Measured ~190 B/object; 128 MB ≈ 670k objects, ~10× the largest
	// observed CI bulk upload. Memory guard, not a quota — S3Concurrency
	// and S3RateLimit bound the actual amplification cost. Keep in sync
	// with nginx.clientMaxBodySize in the NixOS module.
	MaxClosureRequestBody = 128 << 20

	// maxAPIRequestBody bounds small JSON endpoints (complete, request-parts).
	// Worst case: complete with 10,000 parts (S3 hard max) ≈ 700 kB. 12× headroom.
	maxAPIRequestBody = 8 << 20
)

// PendingClosureWriteTimeout is one minute plus one S3 call per object at the
// rate limiter's floor, so a throttled push still gets its response.
func PendingClosureWriteTimeout(n int) time.Duration {
	perObject := time.Duration(float64(time.Second) / ratelimit.RateMin)

	return time.Minute + time.Duration(n)*perObject
}

// extendPendingClosureDeadline lifts the global WriteTimeout, which a push
// with many objects outruns, so the client does not retry a successful push.
func extendPendingClosureDeadline(w http.ResponseWriter, objects int) {
	if err := http.NewResponseController(w).SetWriteDeadline(time.Now().Add(PendingClosureWriteTimeout(objects))); err != nil {
		slog.Debug("Failed to extend write deadline", "error", err)
	}
}

// decodeJSONBody decodes a size-limited JSON request body. It writes a
// 413/400 response and returns false on error.
func decodeJSONBody(w http.ResponseWriter, r *http.Request, limit int64, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, limit)

	if err := json.NewDecoder(r.Body).Decode(dst); err != nil {
		if maxErr, ok := errors.AsType[*http.MaxBytesError](err); ok {
			http.Error(w, fmt.Sprintf("request body exceeds %d bytes", maxErr.Limit), http.StatusRequestEntityTooLarge)

			return false
		}

		http.Error(w, "failed to decode request: "+err.Error(), http.StatusBadRequest)

		return false
	}

	return true
}

type objectWithRefs struct {
	Key     string   `json:"key"`
	Type    string   `json:"type"`
	Refs    []string `json:"refs"`
	NarSize *uint64  `json:"nar_size,omitempty"` // For estimating multipart parts
}

type createPendingClosureRequest struct {
	Closure  *string          `json:"closure"`
	Objects  []objectWithRefs `json:"objects"`
	VerifyS3 bool             `json:"verify_s3,omitempty"`
}

// validateObjects checks every key and size and indexes the objects by key.
// On failure it has written the 400 response.
func (s *Service) validateObjects(w http.ResponseWriter, objects []objectWithRefs) (map[string]objectWithRefs, bool) {
	objectsMap := make(map[string]objectWithRefs, len(objects))

	for _, object := range objects {
		// Security gate: must run before any DB or S3 work.
		if !IsValidUploadKey(object.Key, object.Type) {
			http.Error(w, fmt.Sprintf("invalid object key %q for type %q", object.Key, object.Type), http.StatusBadRequest)

			return nil, false
		}

		// Advisory size limit: nar_size is client-supplied and optional, the
		// real filtering happens in the client based on /api/cache-config.
		if s.MaxNarSize > 0 && object.NarSize != nil && *object.NarSize > s.MaxNarSize {
			http.Error(w, fmt.Sprintf("NAR object %q size %d exceeds server max NAR size %d bytes",
				object.Key, *object.NarSize, s.MaxNarSize), http.StatusBadRequest)

			return nil, false
		}

		objectsMap[object.Key] = object
	}

	return objectsMap, true
}

// CreatePendingClosureHandler handles POST /pending_closures endpoint.
// Request body:
//
//	{
//	 "closure": "26xbg1ndr7hbcncrlf9nhx5is2b25d13.narinfo",
//	 "objects": [
//		 {"key": "26xbg1ndr7hbcncrlf9nhx5is2b25d13.narinfo", "refs": ["nar/1ngi2dxw1f7khrrjamzkkdai393lwcm8s78gvs1ag8k3n82w7bvp.nar.xz"]},
//		 {"key": "nar/1ngi2dxw1f7khrrjamzkkdai393lwcm8s78gvs1ag8k3n82w7bvp.nar.xz", "refs": []}
//	 ]
//	}
//
// Response body:
//
//	{
//	  "id": "1",
//	  "started_at": "2021-08-31T00:00:00Z",
//	  "pending_objects": {
//		  "26xbg1ndr7hbcncrlf9nhx5is2b25d13.narinfo": {"presigned_url": "https://yours3endpoint?authkey=..."},
//		  "nar/1ngi2dxw1f7khrrjamzkkdai393lwcm8s78gvs1ag8k3n82w7bvp.nar.xz": {"presigned_url": "https://yours3endpoint?authkey=..."}
//	   }
//	}
func (s *Service) CreatePendingClosureHandler(w http.ResponseWriter, r *http.Request) {
	slog.Info("Received uploads request", "method", r.Method, "path", r.URL.Path)

	defer closeRequestBody(r)

	req := &createPendingClosureRequest{}
	if !decodeJSONBody(w, r, MaxClosureRequestBody, req) {
		return
	}

	if req.Closure == nil {
		http.Error(w, "missing closure key", http.StatusBadRequest)

		return
	}

	if !strings.HasSuffix(*req.Closure, ".narinfo") {
		http.Error(w, "closure key must end with .narinfo", http.StatusBadRequest)

		return
	}

	if len(req.Objects) == 0 {
		http.Error(w, "missing objects key", http.StatusBadRequest)

		return
	}

	objectsMap, ok := s.validateObjects(w, req.Objects)
	if !ok {
		return
	}

	extendPendingClosureDeadline(w, len(objectsMap))

	upload, err := s.createPendingClosure(r.Context(), s.Pool, *req.Closure, nil, objectsMap, req.VerifyS3)
	if err != nil {
		if s.handleS3Error(w, err, "create pending closure") {
			return
		}

		http.Error(w, "failed to start upload: "+err.Error(), http.StatusInternalServerError)

		return
	}

	writeJSONResponse(w, upload)
}

type completedPart struct {
	PartNumber int    `json:"part_number"`
	ETag       string `json:"etag"`
}

type completeMultipartRequest struct {
	ObjectKey string          `json:"object_key"`
	UploadID  string          `json:"upload_id"`
	Parts     []completedPart `json:"parts"`
}

type NarinfoMetadata struct {
	StorePath   string   `json:"store_path"`
	URL         string   `json:"url"`         // e.g., "nar/xxxxx.nar.zst"
	Compression string   `json:"compression"` // e.g., "zstd"
	NarHash     string   `json:"nar_hash"`    // e.g., "sha256:xxxxx"
	NarSize     uint64   `json:"nar_size"`    // Uncompressed NAR size
	References  []string `json:"references"`  // Store paths (with /nix/store prefix)
	Deriver     *string  `json:"deriver,omitempty"`
	Signatures  []string `json:"signatures,omitempty"`
	CA          *string  `json:"ca,omitempty"`
}

// getValidMultipartUpload validates the object key and upload ID of a
// multipart request and looks up the tracked upload, so clients cannot
// operate on uploads outside the pending-closure book-keeping. On failure it
// writes an error response and returns false.
func (s *Service) getValidMultipartUpload(w http.ResponseWriter, r *http.Request, objectKey, uploadID string) (pg.MultipartUpload, bool) {
	if objectKey == "" {
		http.Error(w, "missing object_key", http.StatusBadRequest)

		return pg.MultipartUpload{}, false
	}

	// Multipart uploads are only ever created for NAR objects.
	if !IsValidUploadKey(objectKey, objectTypeNar) {
		http.Error(w, fmt.Sprintf("invalid object key %q", objectKey), http.StatusBadRequest)

		return pg.MultipartUpload{}, false
	}

	if uploadID == "" {
		http.Error(w, "missing upload_id", http.StatusBadRequest)

		return pg.MultipartUpload{}, false
	}

	queries := pg.New(s.Pool)

	upload, err := queries.GetMultipartUpload(r.Context(), pg.GetMultipartUploadParams{
		UploadID:  uploadID,
		ObjectKey: objectKey,
	})
	if err != nil {
		slog.Error("Failed to get multipart upload", "error", err, "upload_id", uploadID, "object_key", objectKey)
		http.Error(w, "multipart upload not found", http.StatusNotFound)

		return pg.MultipartUpload{}, false
	}

	return upload, true
}

// RequestMorePartsHandler handles POST /api/multipart/request-parts endpoint.
// Requests additional presigned URLs for an existing multipart upload.
func (s *Service) RequestMorePartsHandler(w http.ResponseWriter, r *http.Request) {
	slog.Info("Received request for more parts", "method", r.Method, "path", r.URL.Path)

	defer closeRequestBody(r)

	req := &requestPartsRequest{}
	if !decodeJSONBody(w, r, maxAPIRequestBody, req) {
		return
	}

	if req.StartPartNumber <= 0 {
		http.Error(w, "start_part_number must be positive", http.StatusBadRequest)

		return
	}

	if req.NumParts <= 0 || req.NumParts > 1000 {
		http.Error(w, "num_parts must be between 1 and 1000", http.StatusBadRequest)

		return
	}

	// Validate that the end part number doesn't exceed S3's limit
	endPart := req.StartPartNumber + req.NumParts - 1
	if endPart > 10000 {
		http.Error(w, "requested parts exceed S3 maximum of 10000", http.StatusBadRequest)

		return
	}

	// Verify the upload exists and belongs to a valid pending closure
	upload, ok := s.getValidMultipartUpload(w, r, req.ObjectKey, req.UploadID)
	if !ok {
		return
	}

	slog.Info("Generating additional parts",
		"upload_id", req.UploadID,
		"object_key", req.ObjectKey,
		"start_part_number", req.StartPartNumber,
		"num_parts", req.NumParts,
		"pending_closure_id", upload.PendingClosureID)

	// Generate presigned URLs for the requested parts
	partURLs, err := s.generatePartURLs(r.Context(), req.ObjectKey, req.UploadID, req.StartPartNumber, req.NumParts)
	if err != nil {
		if s.handleS3Error(w, err, "generate part URLs") {
			return
		}

		slog.Error("Failed to generate part URLs", "error", err)
		http.Error(w, fmt.Sprintf("failed to generate part URLs: %v", err), http.StatusInternalServerError)

		return
	}

	// Return the part URLs
	writeJSONResponse(w, requestPartsResponse{
		PartURLs:        partURLs,
		StartPartNumber: req.StartPartNumber,
	})

	slog.Info("Generated additional parts", "upload_id", req.UploadID, "parts", len(partURLs))
}

// CompleteMultipartUploadHandler completes a multipart upload with the list of ETags.
// It handles POST /api/multipart/complete endpoint.
func (s *Service) CompleteMultipartUploadHandler(w http.ResponseWriter, r *http.Request) {
	slog.Info("Received complete multipart upload request", "method", r.Method, "path", r.URL.Path)

	defer closeRequestBody(r)

	req := &completeMultipartRequest{}
	if !decodeJSONBody(w, r, maxAPIRequestBody, req) {
		return
	}

	if len(req.Parts) == 0 {
		http.Error(w, "missing parts", http.StatusBadRequest)

		return
	}

	// Verify the upload is registered before touching S3, so clients cannot
	// finalize multipart uploads outside the pending-closure book-keeping.
	upload, ok := s.getValidMultipartUpload(w, r, req.ObjectKey, req.UploadID)
	if !ok {
		return
	}

	queries := pg.New(s.Pool)

	// Convert to Minio format
	completeParts := make([]minio.CompletePart, len(req.Parts))
	for i, part := range req.Parts {
		completeParts[i] = minio.CompletePart{
			PartNumber: part.PartNumber,
			ETag:       part.ETag,
		}
	}

	// Sort parts by PartNumber (S3 expects ascending order)
	sort.Slice(completeParts, func(i, j int) bool {
		return completeParts[i].PartNumber < completeParts[j].PartNumber
	})

	// Create Core client for multipart operations
	coreClient := minio.Core{Client: s.MinioClient}

	// Wait for rate limiter
	if err := s.S3RateLimiter.Wait(r.Context()); err != nil {
		http.Error(w, fmt.Sprintf("rate limiter context canceled: %v", err), http.StatusServiceUnavailable)

		return
	}

	// Complete multipart upload
	_, err := coreClient.CompleteMultipartUpload(r.Context(), s.Bucket, s.s3Key(req.ObjectKey), req.UploadID, completeParts, minio.PutObjectOptions{})
	if err != nil {
		// The completion may have succeeded despite the error (lost response, or
		// a retry hitting an already-finalized upload). Accept it if the object
		// is now present.
		exists, statErr := s.objectExistsInS3(r.Context(), req.ObjectKey)
		if statErr != nil || !exists {
			if s.handleS3Error(w, err, "complete multipart upload") {
				return
			}

			slog.Error("Failed to complete multipart upload", "error", err, "object_key", req.ObjectKey, "upload_id", req.UploadID)
			http.Error(w, fmt.Sprintf("failed to complete multipart upload: %v", err), http.StatusInternalServerError)

			return
		}

		slog.Warn("CompleteMultipartUpload errored but object exists; treating as success",
			"error", err, "object_key", req.ObjectKey, "upload_id", req.UploadID)

		// The upload may still be open and its row goes away below.
		s.abortMultipartUpload(r.Context(), coreClient, req.ObjectKey, req.UploadID)
	} else {
		s.S3RateLimiter.RecordSuccess()
	}

	// Record the object now rather than at closure commit: if the closure never
	// commits (sibling upload failed, push killed), later closures would keep
	// re-offering this NAR and leak an orphaned multipart upload each time.
	// On error fail the request before dropping the tracking row, so a retry
	// re-attempts the idempotent registration.
	if _, err := s.registerCompletedObject(r.Context(), upload.PendingClosureID, req.ObjectKey); err != nil {
		slog.Error("Failed to register completed object", "error", err, "object_key", req.ObjectKey)
		http.Error(w, "failed to register completed object", http.StatusInternalServerError)

		return
	}

	// Delete the multipart upload tracking row
	if err := queries.DeleteMultipartUpload(r.Context(), req.UploadID); err != nil {
		// Log the error but don't fail the request - the upload already succeeded in S3
		slog.Error("Failed to delete multipart upload tracking row", "error", err, "upload_id", req.UploadID)
	}

	slog.Info("Completed multipart upload", "object_key", req.ObjectKey, "upload_id", req.UploadID, "parts", len(req.Parts))

	w.WriteHeader(http.StatusNoContent)
}

// registerCompletedObject records an object the push has uploaded. It tells
// whether the push still had its pending row for it.
func (s *Service) registerCompletedObject(ctx context.Context, pendingClosureID int64, objectKey string) (bool, error) {
	rows, err := pg.New(s.Pool).RegisterCompletedObject(ctx, pg.RegisterCompletedObjectParams{
		Key:              objectKey,
		PendingClosureID: pendingClosureID,
	})
	if err != nil {
		return false, fmt.Errorf("register completed object %q: %w", objectKey, err)
	}

	return rows > 0, nil
}

type completeUploadRequest struct {
	ObjectKey string `json:"object_key"`
	// PushID is the pending closure or push that uploaded the object.
	PushID string `json:"push_id,omitempty"`
}

// CompleteUploadHandler handles POST /api/uploads/complete. Clients call it
// after a presigned PUT so the object is recorded even if its push never
// commits. A request without push_id, as older clients send it, records nothing.
func (s *Service) CompleteUploadHandler(w http.ResponseWriter, r *http.Request) {
	defer closeRequestBody(r)

	req := &completeUploadRequest{}
	if !decodeJSONBody(w, r, maxAPIRequestBody, req) {
		return
	}

	if req.ObjectKey == "" {
		http.Error(w, "missing object_key", http.StatusBadRequest)

		return
	}

	if req.PushID == "" {
		w.WriteHeader(http.StatusNoContent)

		return
	}

	id, err := strconv.ParseInt(req.PushID, 10, 64)
	if err != nil {
		http.Error(w, "invalid push_id", http.StatusBadRequest)

		return
	}

	registered, err := s.registerCompletedObject(r.Context(), id, req.ObjectKey)
	if err != nil {
		slog.Error("Failed to register completed object", "error", err, "object_key", req.ObjectKey)
		http.Error(w, "failed to register completed object", http.StatusInternalServerError)

		return
	}

	// The registration can arrive after the commit recorded the object.
	if !registered {
		present, err := pg.New(s.Pool).GetLiveObjects(r.Context(), []string{req.ObjectKey})
		if err != nil || len(present) == 0 {
			http.Error(w, "object is not pending upload", http.StatusNotFound)

			return
		}
	}

	w.WriteHeader(http.StatusNoContent)
}

// objectExistsInS3 reports whether objectKey is present in the bucket.
func (s *Service) objectExistsInS3(ctx context.Context, objectKey string) (bool, error) {
	if err := s.S3RateLimiter.Wait(ctx); err != nil {
		return false, fmt.Errorf("rate limiter: %w", err)
	}

	_, err := s.MinioClient.StatObject(ctx, s.Bucket, s.s3Key(objectKey), minio.StatObjectOptions{})
	if err != nil {
		if isRateLimitError(err) {
			s.S3RateLimiter.RecordThrottle()
		}

		if minio.ToErrorResponse(err).Code == minio.NoSuchKey {
			s.S3RateLimiter.RecordSuccess()

			return false, nil
		}

		return false, fmt.Errorf("stat object %q: %w", objectKey, err)
	}

	s.S3RateLimiter.RecordSuccess()

	return true, nil
}

// RealisationMetadata is a realisation to sign (see signing.Realisation).
type RealisationMetadata struct {
	DrvPath               string            `json:"drv_path,omitempty"`
	OutputName            string            `json:"output_name,omitempty"`
	ID                    string            `json:"id,omitempty"`
	OutPath               string            `json:"out_path"`
	DependentRealisations map[string]string `json:"dependent_realisations,omitempty"`
}

type signNarinfosRequest struct {
	Narinfos map[string]NarinfoMetadata `json:"narinfos"`
	// Claim is set by clients that publish what Claimed in the answer names.
	Claim        bool                           `json:"claim,omitempty"`
	Realisations map[string]RealisationMetadata `json:"realisations,omitempty"`
}

type signNarinfosResponse struct {
	Signatures map[string][]string `json:"signatures"`
	// Claimed holds, for each narinfo another push published a different
	// build of, that build's narinfo. The client publishes it in place of
	// its own.
	Claimed map[string]NarinfoMetadata `json:"claimed,omitempty"`
	// Published holds, for each narinfo another push committed meanwhile,
	// the key of its NAR. The client uploads no narinfo for it.
	Published map[string]string `json:"published,omitempty"`
}

var errPushNotFound = errors.New("push not found")

// claimNarinfos records the signed narinfos as the builds this cache
// publishes and returns those that lost to an earlier claim.
func (s *Service) claimNarinfos(
	ctx context.Context, pushID int64, narinfos map[string]NarinfoMetadata, signatures map[string][]string,
) (*narinfoClaim, error) {
	params := pg.ClaimNarinfosParams{PushID: pushID}

	for key, meta := range narinfos {
		meta.Signatures = signatures[key]

		encoded, err := json.Marshal(meta)
		if err != nil {
			return nil, fmt.Errorf("encoding narinfo %s: %w", key, err)
		}

		params.Keys = append(params.Keys, key)
		params.NarKeys = append(params.NarKeys, meta.URL)
		params.Narinfos = append(params.Narinfos, encoded)
	}

	// A push that wins every key outright needs no transaction.
	answer, err := pg.New(s.Pool).ClaimNarinfos(ctx, params)
	if err == nil {
		return decodeClaim(answer)
	}

	var pgError *pgconn.PgError
	if !errors.As(err, &pgError) || pgError.Code != claimNeedsTransaction {
		return nil, claimError(err)
	}

	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin: %w", err)
	}

	defer func() { _ = tx.Rollback(ctx) }()

	params.InTransaction = true

	answer, err = pg.New(tx).ClaimNarinfos(ctx, params)
	if err != nil {
		return nil, claimError(err)
	}

	claim, err := decodeClaim(answer)
	if err != nil {
		return nil, err
	}

	// Still holding the claim rows, so nobody publishes under these keys
	// before the deleted build's narinfos are gone.
	if err := s.removeNarinfos(ctx, claim.Taken); err != nil {
		return nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit: %w", err)
	}

	return claim, nil
}

// claimNeedsTransaction is the SQLSTATE claim_narinfos fails with.
const claimNeedsTransaction = "NK301"

type narinfoClaim struct {
	Lost      map[string]NarinfoMetadata `json:"lost"`
	Published map[string]string          `json:"published"`
	Taken     []string                   `json:"taken"`
}

func decodeClaim(answer []byte) (*narinfoClaim, error) {
	claim := &narinfoClaim{}
	if err := json.Unmarshal(answer, claim); err != nil {
		return nil, fmt.Errorf("decoding claim: %w", err)
	}

	return claim, nil
}

func claimError(err error) error {
	var pgError *pgconn.PgError
	if errors.As(err, &pgError) && strings.HasPrefix(pgError.Message, "Push does not exist") {
		return errPushNotFound
	}

	return fmt.Errorf("claiming narinfos: %w", err)
}

func (s *Service) removeNarinfos(ctx context.Context, keys []string) error {
	if len(keys) == 0 {
		return nil
	}

	objects := make(chan minio.ObjectInfo, len(keys))
	for _, key := range keys {
		objects <- minio.ObjectInfo{Key: s.s3Key(key)}
	}

	close(objects)

	for result := range s.MinioClient.RemoveObjects(ctx, s.Bucket, objects, minio.RemoveObjectsOptions{}) {
		if result.Err != nil {
			return fmt.Errorf("removing narinfo %s of a deleted build: %w", result.ObjectName, result.Err)
		}
	}

	return nil
}

// SignNarinfosHandler handles POST /api/pending_closures/{id}/sign endpoint.
// Signs narinfo and realisation metadata and returns signatures for client to upload.
// Request body: JSON with narinfos and realisations metadata
// Response body: JSON with signatures map.
func (s *Service) SignNarinfosHandler(w http.ResponseWriter, r *http.Request) {
	slog.Info("Received sign narinfos request", "method", r.Method, "path", r.URL.Path)

	defer closeRequestBody(r)

	parsedUploadID, ok := parsePendingClosureID(w, r)
	if !ok {
		return
	}

	// Parse request body with narinfo metadata.
	// Same scale as create: one entry per store path in the closure.
	req := &signNarinfosRequest{}
	if !decodeJSONBody(w, r, MaxClosureRequestBody, req) {
		return
	}

	// Get list of valid pending objects for this closure to validate against
	queries := pg.New(s.Pool)

	validObjectKeys, err := queries.GetPendingObjectKeys(r.Context(), parsedUploadID)
	if err != nil {
		slog.Error("Failed to get pending objects", "id", parsedUploadID, "error", err)
		http.Error(w, "failed to get pending objects", http.StatusInternalServerError)

		return
	}

	// Create a set of valid object keys for O(1) lookup
	validKeys := make(map[string]bool, len(validObjectKeys))
	for _, key := range validObjectKeys {
		validKeys[key] = true
	}

	count := len(req.Narinfos) + len(req.Realisations)
	signaturesMap := make(map[string][]string, count)
	narInfos := make(map[string]*signing.NarInfo, len(req.Narinfos))

	for objectKey, meta := range req.Narinfos {
		// Validate objectKey belongs to this pending closure
		if !validKeys[objectKey] {
			slog.Error("Invalid narinfo key: not part of pending closure", "object_key", objectKey, "closure_id", parsedUploadID)
			http.Error(w, "invalid narinfo key: not part of this pending closure", http.StatusForbidden)

			return
		}

		// The narinfo is published under its key, so it has to describe that path.
		if key, err := storePathToNarinfoKey(meta.StorePath); err != nil || key != objectKey {
			http.Error(w, fmt.Sprintf("narinfo %s is for another store path: %s", objectKey, meta.StorePath), http.StatusBadRequest)

			return
		}

		// Initialize as empty slice to ensure JSON serializes as [] not null
		signaturesMap[objectKey] = make([]string, 0, len(s.SigningKeys))
		narInfos[objectKey] = &signing.NarInfo{
			StorePath:  meta.StorePath,
			NarHash:    meta.NarHash,
			NarSize:    meta.NarSize,
			References: meta.References,
		}
	}

	if count == 0 {
		writeJSONResponse(w, signNarinfosResponse{Signatures: signaturesMap})

		return
	}

	// Without signers, narinfos need no fingerprint.
	fingerprints := make(map[string][]byte, count)
	if len(s.SigningKeys) > 0 {
		fingerprints, err = signing.NarInfoFingerprints(narInfos)
		if err != nil {
			slog.Error("Failed to sign narinfos", "error", err)
			http.Error(w, fmt.Sprintf("failed to sign narinfos: %v", err), http.StatusInternalServerError)

			return
		}
	}

	for objectKey, meta := range req.Realisations {
		if !validKeys[objectKey] {
			slog.Error("Invalid realisation key: not part of pending closure", "object_key", objectKey, "closure_id", parsedUploadID)
			http.Error(w, "invalid realisation key: not part of this pending closure", http.StatusForbidden)

			return
		}

		realisation := &signing.Realisation{
			DrvPath:               meta.DrvPath,
			OutputName:            meta.OutputName,
			ID:                    meta.ID,
			OutPath:               meta.OutPath,
			DependentRealisations: meta.DependentRealisations,
		}

		fingerprint, err := signing.GenerateRealisationFingerprint(realisation)
		if err != nil {
			http.Error(w, fmt.Sprintf("invalid realisation %q: %v", objectKey, err), http.StatusBadRequest)

			return
		}

		// The signature must only fit this key.
		if realisation.Key() != objectKey {
			http.Error(w, fmt.Sprintf("realisation %q does not belong to key %q", realisation.Key(), objectKey), http.StatusBadRequest)

			return
		}

		fingerprints[objectKey] = fingerprint
		signaturesMap[objectKey] = make([]string, 0, len(s.SigningKeys))
	}

	for i, signer := range s.SigningKeys {
		if signer == nil {
			http.Error(w, "signing key cannot be nil", http.StatusInternalServerError)

			return
		}

		signerName := fmt.Sprintf("index %d", i)
		if publicKey, err := signer.PublicKey(); err == nil {
			signerName, _, _ = strings.Cut(publicKey, ":")
		}

		signatures, err := signer.SignFingerprints(r.Context(), fingerprints)
		if err != nil {
			slog.Error("Failed to sign narinfos", "signer", signerName, "error", err)
			http.Error(w, fmt.Sprintf("failed to sign narinfos: %v", err), http.StatusInternalServerError)

			return
		}

		if len(signatures) != len(fingerprints) {
			slog.Error("Signer returned unexpected signature count", "signer", signerName, "got", len(signatures), "want", len(fingerprints))
			http.Error(w, "failed to sign narinfos: unexpected signature count", http.StatusInternalServerError)

			return
		}

		for objectKey, signature := range signatures {
			existing, ok := signaturesMap[objectKey]
			if !ok {
				slog.Error("Signer returned unexpected object key", "signer", signerName, "object_key", objectKey)
				http.Error(w, "failed to sign narinfos: unexpected object key", http.StatusInternalServerError)

				return
			}

			signaturesMap[objectKey] = append(existing, signature)
		}
	}

	claim := &narinfoClaim{}

	if req.Claim {
		claim, err = s.claimNarinfos(r.Context(), parsedUploadID, req.Narinfos, signaturesMap)
	}

	if err != nil {
		if errors.Is(err, errPushNotFound) {
			http.Error(w, "push not found", http.StatusNotFound)

			return
		}

		slog.Error("Failed to claim narinfos", "id", parsedUploadID, "error", err)
		http.Error(w, "failed to claim narinfos: "+err.Error(), http.StatusInternalServerError)

		return
	}

	slog.Info("Signed narinfos", "id", parsedUploadID, "count", len(signaturesMap),
		"claimed", len(claim.Lost), "published", len(claim.Published))

	writeJSONResponse(w, signNarinfosResponse{Signatures: signaturesMap, Claimed: claim.Lost, Published: claim.Published})
}

// CommitPendingClosureHandler handles POST /api/pending_closures/{id}/complete endpoint.
// Commits the pending closure to the database after all objects have been uploaded.
// Request body: empty (all uploads should be complete before calling this)
// Response body: -.
func (s *Service) CommitPendingClosureHandler(w http.ResponseWriter, r *http.Request) {
	slog.Info("Received complete upload request", "method", r.Method, "path", r.URL.Path)

	defer closeRequestBody(r)

	parsedUploadID, ok := parsePendingClosureID(w, r)
	if !ok {
		return
	}

	// Commit the pending closure (all objects including narinfos should already be uploaded)
	objects, took, err := s.timedCommit(r.Context(), func(ctx context.Context) (int64, error) {
		return commitPendingClosure(ctx, s.Pool, parsedUploadID)
	})
	if err != nil {
		if errors.Is(err, errPendingClosureNotFound) {
			http.Error(w, "pending closure not found", http.StatusNotFound)

			return
		}

		slog.Error("Failed to complete upload", "id", parsedUploadID, "error", err)

		http.Error(w, fmt.Sprintf("failed to complete upload: %v", err), http.StatusInternalServerError)

		return
	}

	slog.Info("Completed upload", "id", parsedUploadID, "objects", objects, "duration", took)

	w.WriteHeader(http.StatusNoContent)
}

// CleanupPendingClosuresHandler handles DELETE /api/pending_closures?older-than=1h endpoint.
// Request body: -
// Response body: -.
func (s *Service) CleanupPendingClosuresHandler(w http.ResponseWriter, r *http.Request) {
	slog.Info("Received cleanup request", "method", r.Method, "path", r.URL.Path)

	olderThanParam := r.URL.Query().Get("older-than")
	if olderThanParam == "" {
		olderThanParam = "1h"
	}

	olderThan, err := time.ParseDuration(olderThanParam)
	if err != nil {
		http.Error(w, fmt.Sprintf("invalid duration: %v", err), http.StatusBadRequest)

		return
	}

	if _, err := s.cleanupPendingClosures(r.Context(), olderThan); err != nil {
		http.Error(w, fmt.Sprintf("cleanup failed: %v", err), http.StatusInternalServerError)

		return
	}

	w.WriteHeader(http.StatusNoContent)
}
