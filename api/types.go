package api

import "time"

// GCStats contains statistics about a garbage collection run.
type GCStats struct {
	// FailedUploadsDeleted is the number of failed/incomplete uploads cleaned up
	FailedUploadsDeleted int `json:"failed_uploads_deleted"`

	// OldClosuresDeleted is the number of closures older than the threshold that were deleted
	OldClosuresDeleted int `json:"old_closures_deleted"`

	// ObjectsMarkedForDeletion is the number of unreachable objects marked as deleted
	ObjectsMarkedForDeletion int `json:"objects_marked_for_deletion"`

	// ObjectsDeletedAfterGracePeriod is the number of objects actually removed from S3 and database after the grace period
	ObjectsDeletedAfterGracePeriod int `json:"objects_deleted_after_grace_period"`

	// ObjectsFailedToDelete is the number of objects that couldn't be deleted from S3 and stay tombstoned for the next run
	ObjectsFailedToDelete int `json:"objects_failed_to_delete"`
}

type GCTaskState string

const (
	GCTaskStateRunning   GCTaskState = "running"
	GCTaskStateSucceeded GCTaskState = "succeeded"
	GCTaskStateFailed    GCTaskState = "failed"
)

type GCTaskPhase string

const (
	GCTaskPhaseCleanupPendingUploads GCTaskPhase = "cleanup_pending_uploads"
	GCTaskPhaseCleanupOldClosures    GCTaskPhase = "cleanup_old_closures"
	GCTaskPhaseCleanupOrphanObjects  GCTaskPhase = "cleanup_orphan_objects"
	GCTaskPhaseVacuumTables          GCTaskPhase = "vacuum_tables"
	// GCTaskPhaseOtherReplica is reported by a replica without the task while
	// the GC advisory lock is held. It has no progress to report.
	GCTaskPhaseOtherReplica GCTaskPhase = "running_on_another_replica"
)

// GCTaskParams captures the normalized request parameters for a GC run.
// Struct equality is used by the task store to deduplicate identical requests.
type GCTaskParams struct {
	OlderThan              string `json:"older_than"`
	FailedUploadsOlderThan string `json:"failed_uploads_older_than"`
	Force                  bool   `json:"force"`
}

// GCTaskStatus is the full snapshot of a GC task, returned by both the
// start endpoint (202 Accepted) and the polling endpoint (200 OK).
type GCTaskStatus struct {
	State      GCTaskState  `json:"state"`
	Phase      GCTaskPhase  `json:"phase,omitempty"`
	Params     GCTaskParams `json:"params"`
	Stats      GCStats      `json:"stats"`
	Error      string       `json:"error,omitempty"`
	StartedAt  time.Time    `json:"started_at"`
	UpdatedAt  time.Time    `json:"updated_at"`
	FinishedAt *time.Time   `json:"finished_at,omitempty"`
}

// GCConflictResponse is returned with 409 Conflict when a different GC task
// is already active.
type GCConflictResponse struct {
	Error      string       `json:"error"`
	ActiveTask GCTaskStatus `json:"active_task"`
}

// CacheStats is returned by GET /api/cache-stats for the landing page widget.
type CacheStats struct {
	// Objects is the number of live objects in the cache.
	Objects int64 `json:"objects"`

	// LogicalBytes is the uncompressed size of live objects in bytes.
	LogicalBytes int64 `json:"logical_bytes"`
}

// CacheConfig is returned by GET /api/cache-config and tells CI integrations
// how to configure Nix (substituter, trusted keys) and which OIDC audience
// to request when fetching a token.
type CacheConfig struct {
	// SubstituterURL is the read path clients should add to extra-substituters.
	// Empty if the server was not started with --cache-url.
	SubstituterURL string `json:"substituter_url"`

	// PublicKeys lists the cache's signing keys in nix.conf format ("name:base64").
	PublicKeys []string `json:"public_keys"`

	// OIDCAudience is the audience to request when fetching an OIDC token for
	// the issuer passed via ?issuer=. Empty if no issuer was requested or no
	// matching provider is configured.
	OIDCAudience string `json:"oidc_audience,omitempty"`

	// MaxNarSize is the maximum uncompressed NAR size in bytes the server
	// accepts. Clients skip closures containing larger paths. 0 means unlimited.
	MaxNarSize uint64 `json:"max_nar_size,omitempty"`

	// UpstreamCacheKeyNames lists signing key names of trusted upstream
	// caches. Clients skip non-root closure paths whose signatures include one
	// of these names. Empty disables the filter.
	UpstreamCacheKeyNames []string `json:"upstream_cache_key_names,omitempty"`

	// Pushes is true if the server has POST /api/pushes. Older servers omit it.
	Pushes bool `json:"pushes,omitempty"`

	// BuildTraces is true if the server accepts build-trace-v2/ realisations (Nix >= 2.35).
	BuildTraces bool `json:"build_traces,omitempty"`
}
