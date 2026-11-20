package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/Mic92/niks3/api"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// gcAdvisoryLockKey serializes GC across replicas sharing one database.
// GCTaskStore only dedupes within a process.
const gcAdvisoryLockKey int64 = 0x6e696b73336763 // "niks3gc"

// recordingPushesLockKey makes a mark wait for pushes that are recording their objects.
const recordingPushesLockKey int64 = 0x6e696b73337075 // "niks3pu"

var errGCAlreadyRunning = errors.New("another garbage collection is already running on this database")

// acquireGCLock takes the GC advisory lock on a dedicated connection. The
// returned func unlocks and releases the connection. Returns
// errGCAlreadyRunning if the lock is held elsewhere.
func acquireGCLock(ctx context.Context, pool *pgxpool.Pool) (func(), error) {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to acquire connection for GC lock: %w", err)
	}

	var acquired bool
	if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", gcAdvisoryLockKey).Scan(&acquired); err != nil {
		conn.Release()

		return nil, fmt.Errorf("failed to query GC advisory lock: %w", err)
	}

	if !acquired {
		conn.Release()

		return nil, errGCAlreadyRunning
	}

	// Fresh context so unlock runs even if the GC context is done.
	//nolint:contextcheck // detached on purpose
	release := func() {
		if _, err := conn.Exec(context.Background(), "SELECT pg_advisory_unlock($1)", gcAdvisoryLockKey); err != nil {
			slog.Error("failed to release GC advisory lock", "error", err)
		}

		conn.Release()
	}

	return release, nil
}

// GetClosureHandler handles the GET /closures/<key> endpoint.
func (s *Service) GetClosureHandler(w http.ResponseWriter, r *http.Request) {
	slog.Info("Received get closure request", "method", r.Method, "path", r.URL.Path)

	key := r.PathValue("key")
	if key == "" {
		http.Error(w, "missing key", http.StatusBadRequest)

		return
	}

	closure, err := getClosure(r.Context(), s.Pool, key)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			http.Error(w, "closure not found", http.StatusNotFound)

			return
		}

		http.Error(w, "failed to get closure objects: "+err.Error(), http.StatusInternalServerError)

		return
	}

	w.Header().Set("Content-Type", "application/json")

	err = json.NewEncoder(w).Encode(closure)
	if err != nil {
		http.Error(w, "failed to encode response: "+err.Error(), http.StatusInternalServerError)

		return
	}
}

// CleanupClosuresOlder handles the DELETE /closures endpoint.
// It validates parameters, starts an asynchronous GC task, and returns
// 202 Accepted with the task status. Identical in-flight requests are
// deduplicated; conflicting ones receive 409 Conflict.
func (s *Service) CleanupClosuresOlder(w http.ResponseWriter, r *http.Request) {
	slog.Info("Starting cleanup of old closures", "method", r.Method, "path", r.URL.Path)

	olderThan := r.URL.Query().Get("older-than")
	if olderThan == "" {
		http.Error(w, "missing age", http.StatusBadRequest)

		return
	}

	age, err := time.ParseDuration(olderThan)
	if err != nil {
		http.Error(w, "failed to parse age: "+err.Error(), http.StatusBadRequest)

		return
	}

	if age < 0 {
		http.Error(w, "older-than must not be negative", http.StatusBadRequest)

		return
	}

	// Clean up pending closures first (failed/stale uploads)
	// Use separate timeout if provided, otherwise default to 6 hours
	// This is longer than presigned URL validity (5h) to avoid aborting active uploads
	failedUploadsOlderThan := r.URL.Query().Get("failed-uploads-older-than")
	if failedUploadsOlderThan == "" {
		// Fallback to old parameter name for backwards compatibility
		failedUploadsOlderThan = r.URL.Query().Get("pending-older-than")
	}

	if failedUploadsOlderThan == "" {
		failedUploadsOlderThan = "6h"
	}

	pendingAge, err := time.ParseDuration(failedUploadsOlderThan)
	if err != nil {
		http.Error(w, "failed to parse failed-uploads-older-than: "+err.Error(), http.StatusBadRequest)

		return
	}

	if pendingAge < 0 {
		http.Error(w, "failed-uploads-older-than must not be negative", http.StatusBadRequest)

		return
	}

	force := r.URL.Query().Get("force") == "true"

	params := api.GCTaskParams{
		OlderThan:              olderThan,
		FailedUploadsOlderThan: failedUploadsOlderThan,
		Force:                  force,
	}

	result := s.GCTasks.Start(params)

	if result.Conflict {
		writeJSONStatus(w, http.StatusConflict, api.GCConflictResponse{
			Error:      "a different garbage collection is already running",
			ActiveTask: result.Status,
		})

		return
	}

	if result.IsNew {
		// Deliberately not derived from r.Context(): see runGarbageCollection.
		go s.runGarbageCollection(result.Task, age, pendingAge, force) //nolint:contextcheck
	}

	writeJSONStatus(w, http.StatusAccepted, result.Status)
}

// runGarbageCollection executes the full GC sequence in a background goroutine,
// updating the task snapshot after each phase. Client disconnects do not cancel
// it, but shutdown does, or Pool.Close waits for the advisory lock connection.
// An interrupted sweep leaves tombstones that the next run reaps.
func (s *Service) runGarbageCollection(task *gcTask, age, pendingAge time.Duration, force bool) {
	ctx := context.Background()
	if s.Streams != nil {
		ctx = s.Streams
	}

	stats := &api.GCStats{}

	start := time.Now()
	defer func() {
		snap := task.snapshot()
		result := "succeeded"
		if snap.State == api.GCTaskStateFailed {
			result = "failed"
		}

		s.Metrics.recordGC(result, time.Since(start), snap.Stats)
	}()

	release, err := acquireGCLock(ctx, s.Pool)
	if err != nil {
		if errors.Is(err, errGCAlreadyRunning) {
			task.fail(*stats, err.Error())

			return
		}

		task.fail(*stats, "failed to acquire GC lock: "+err.Error())

		return
	}

	// Report the run finished only once the lock is free: a run started on
	// that report would otherwise find the lock held and fail.
	err = func() error {
		defer release()

		return s.collectGarbageLocked(ctx, task, stats, age, pendingAge, force)
	}()
	if err != nil {
		task.fail(*stats, err.Error())

		return
	}

	task.succeed(*stats)
}

func (s *Service) collectGarbageLocked(
	ctx context.Context, task *gcTask, stats *api.GCStats, age, pendingAge time.Duration, force bool,
) error {
	task.setPhase(api.GCTaskPhaseCleanupPendingUploads)

	failedUploadsCount, err := s.cleanupPendingClosures(ctx, pendingAge)
	if err != nil {
		return fmt.Errorf("failed to cleanup pending closures: %w", err)
	}

	stats.FailedUploadsDeleted = failedUploadsCount
	task.updateStats(*stats)

	task.setPhase(api.GCTaskPhaseCleanupOldClosures)

	// Without pin rules nobody can read a previous target.
	var grace time.Duration
	if len(s.MTLSPinReadRules) > 0 {
		grace = s.PinReadGrace
	}

	oldClosuresCount, err := deleteClosuresBefore(ctx, s.Pool, time.Now().UTC().Add(-age), grace)
	if err != nil {
		return fmt.Errorf("failed to cleanup old closures: %w", err)
	}

	stats.OldClosuresDeleted = oldClosuresCount
	task.updateStats(*stats)

	task.setPhase(api.GCTaskPhaseCleanupOrphanObjects)

	var gracePeriod int32
	if force {
		// Force mode: immediate deletion (grace period = 0)
		gracePeriod = 0

		slog.Warn("Force mode enabled - objects will be deleted immediately without grace period")
	} else {
		// Use same grace period for object cleanup as pending closure cleanup
		// This ensures no pending closure can resurrect an object being deleted
		gracePeriod = int32(pendingAge.Seconds())
	}

	objectStats, err := s.cleanupOrphanObjects(ctx, gracePeriod, func(live ObjectCleanupStats) {
		stats.ObjectsMarkedForDeletion = live.MarkedCount
		stats.ObjectsDeletedAfterGracePeriod = live.DeletedCount
		stats.ObjectsFailedToDelete = live.FailedCount
		task.updateStats(*stats)
	})

	// Always reconcile final object stats from the returned value,
	// which includes counts from the last batch flush that may not
	// have triggered an onProgress callback.
	if objectStats != nil {
		stats.ObjectsMarkedForDeletion = objectStats.MarkedCount
		stats.ObjectsDeletedAfterGracePeriod = objectStats.DeletedCount
		stats.ObjectsFailedToDelete = objectStats.FailedCount
	}

	if err != nil {
		return fmt.Errorf("failed to cleanup orphan objects: %w", err)
	}

	slog.Info(
		"Garbage collection completed",
		"failed-uploads-deleted", stats.FailedUploadsDeleted,
		"old-closures-deleted", stats.OldClosuresDeleted,
		"objects-marked-for-deletion", stats.ObjectsMarkedForDeletion,
		"objects-deleted-after-grace-period", stats.ObjectsDeletedAfterGracePeriod,
		"objects-failed-to-delete", stats.ObjectsFailedToDelete,
	)

	task.setPhase(api.GCTaskPhaseVacuumTables)
	s.vacuumGCTables(ctx)

	return nil
}

// GCStatusHandler handles GET /api/gc/status. Behind a load balancer a poll can
// reach a replica that did not start the run. It reports the run as in progress
// while the GC advisory lock is held.
func (s *Service) GCStatusHandler(w http.ResponseWriter, r *http.Request) {
	status, ok := s.GCTasks.Get()
	if ok {
		writeJSONResponse(w, status)

		return
	}

	held, err := gcLockHeld(r.Context(), s.Pool)
	if err != nil {
		// A 404 would tell a client that saw the run that it has ended.
		slog.Error("failed to check GC advisory lock", "error", err)
		http.Error(w, "could not check for a garbage collection on another replica", http.StatusServiceUnavailable)

		return
	}

	if !held {
		http.Error(w, "no garbage collection has run yet", http.StatusNotFound)

		return
	}

	now := time.Now().UTC()

	writeJSONResponse(w, api.GCTaskStatus{
		State:     api.GCTaskStateRunning,
		Phase:     api.GCTaskPhaseOtherReplica,
		StartedAt: now,
		UpdatedAt: now,
	})
}

// gcLockHeld reports whether any session holds the GC advisory lock. pg_locks
// splits the 64-bit key into classid and objid, and lists the whole cluster.
func gcLockHeld(ctx context.Context, pool *pgxpool.Pool) (bool, error) {
	var held bool

	key := uint64(gcAdvisoryLockKey)
	classID, objID := int64(key>>32), int64(key&0xffffffff)

	err := pool.QueryRow(ctx,
		`SELECT EXISTS (
			SELECT 1 FROM pg_locks
			WHERE locktype = 'advisory' AND granted
			  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
			  AND objsubid = 1 AND classid = $1 AND objid = $2
		)`,
		classID, objID,
	).Scan(&held)
	if err != nil {
		return false, fmt.Errorf("query pg_locks: %w", err)
	}

	return held, nil
}

// vacuumGCTables runs VACUUM ANALYZE on all tables modified during garbage collection.
// This reclaims space from deleted rows and updates query planner statistics.
// Failures are logged but don't cause the GC to fail.
func (s *Service) vacuumGCTables(ctx context.Context) {
	tables := []string{"pending_closures", "commit_receipts", "pending_objects", "multipart_uploads", "closures", "objects"}
	for _, table := range tables {
		if _, err := s.Pool.Exec(ctx, "VACUUM ANALYZE "+table); err != nil {
			// Log but don't fail - vacuum is nice to have but not critical
			slog.Warn("Failed to vacuum table", "table", table, "error", err)
		} else {
			slog.Info("Vacuumed table", "table", table)
		}
	}
}
