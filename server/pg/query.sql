-- name: InsertPendingClosure :one
INSERT INTO pending_closures (started_at, key)
VALUES (timezone('UTC', now()), $1)
RETURNING *;

-- name: InsertPush :one
INSERT INTO pending_closures (started_at, key, roots)
VALUES (timezone('UTC', now()), $1, $2)
RETURNING *;

-- name: CommitPush :one
SELECT commit_push($1::bigint)::bigint;

-- name: AwaitRecordingPushes :exec
-- Waits until every push that is recording its objects has committed.
SELECT pg_advisory_xact_lock(sqlc.arg(lock_key)::bigint);

-- name: JoinRecordingPushes :exec
-- Makes the next mark wait until this transaction has committed.
SELECT pg_advisory_xact_lock_shared(sqlc.arg(lock_key)::bigint);

-- name: RecordPendingObjects :many
-- Records the objects of a push that are not live, or that would gain
-- references or a size. With every_object it records all of them.
INSERT INTO pending_objects (pending_closure_id, key, refs, size)
SELECT
    sqlc.arg(pending_closure_id)::bigint,
    t.key,
    t.refs,
    t.size
FROM jsonb_to_recordset(sqlc.arg(objects)::jsonb) AS t (key varchar, refs varchar [], size bigint)
WHERE sqlc.arg(every_object)::bool OR NOT EXISTS (
    SELECT 1 FROM objects AS o
    WHERE o.key = t.key
      AND o.deleted_at IS NULL
      AND o.refs @> t.refs
      AND (o.size IS NOT NULL OR t.size IS NULL)
)
RETURNING key;

-- name: InsertPendingObjects :copyfrom
INSERT INTO pending_objects (pending_closure_id, key, refs, size) VALUES ($1, $2, $3, $4);

-- name: GetObjectStats :one
SELECT object_count, total_bytes FROM object_stats WHERE id;

-- name: RecountObjectStats :exec
-- Counts the live objects again once the count is five minutes old, or 100
-- times as old as the count took. recount_at is set after the count ran.
-- A server skips the count while another one is at it.
WITH due AS (
    SELECT id FROM object_stats
    WHERE recount_at < timezone('UTC', now())
    FOR UPDATE SKIP LOCKED
)

UPDATE object_stats AS s
SET
    (object_count, total_bytes) = (
        SELECT
            count(*),
            coalesce(sum(size), 0)
        FROM objects
        WHERE deleted_at IS NULL
    ),
    recount_at = timezone('UTC', clock_timestamp())
    + greatest(interval '5 minutes', 100 * (clock_timestamp() - statement_timestamp()))
FROM due
WHERE s.id = due.id;

-- name: CountPendingClosures :one
SELECT count(*) FROM pending_closures;

-- name: DeletePendingClosure :exec
-- Drop a pending closure this server could not hand to the client. Its
-- pending objects and multipart uploads cascade.
DELETE FROM pending_closures WHERE id = $1;

-- name: GetPendingObjectKeys :many
SELECT key FROM pending_objects
WHERE pending_closure_id = $1;

-- name: GetExistingObjects :many
-- Waits for a sweep holding a row, so the push's upload cannot land before the
-- sweep's S3 delete.
WITH ct AS (
    SELECT timezone('UTC', now()) AS now
)

SELECT
    o.key AS key,
    (CASE
        WHEN o.first_deleted_at IS NULL THEN NULL
        ELSE ct.now - o.first_deleted_at
    END)::interval AS deleted_at,
    o.refs AS refs
FROM objects AS o, ct
WHERE key = any($1::varchar [])
FOR KEY SHARE OF o;

-- name: GetLiveObjects :many
-- GC-marked objects may vanish from S3 any moment, so they count as absent.
SELECT key FROM objects
WHERE key = any($1::varchar []) AND deleted_at IS NULL;

-- name: MarkLostObjects :exec
-- Tombstones objects S3 lost. Skips a row whose NARs differ from the given
-- refs, since it was uploaded again, and one another push has pending, since
-- that push may commit it without an upload. Byte order avoids deadlocks.
WITH lost AS (
    SELECT o.key
    FROM objects AS o
    INNER JOIN jsonb_to_recordset(sqlc.arg(objects)::jsonb) AS t (key varchar, refs varchar []) ON t.key = o.key
    WHERE o.deleted_at IS NULL
      AND (
          t.refs IS NULL
          OR ARRAY(SELECT DISTINCT r FROM unnest(o.refs) AS r WHERE r LIKE 'nar/%' ORDER BY r)
          = ARRAY(SELECT DISTINCT r FROM unnest(t.refs) AS r WHERE r LIKE 'nar/%' ORDER BY r)
      )
      AND NOT EXISTS (
          SELECT 1 FROM pending_objects AS po
          WHERE po.key = o.key AND po.pending_closure_id <> sqlc.arg(push_id)::bigint
      )
    ORDER BY o.key COLLATE "C"
    FOR NO KEY UPDATE OF o
)

UPDATE objects AS o
SET
    deleted_at = timezone('UTC', now()),
    first_deleted_at = timezone('UTC', now())
FROM lost
WHERE o.key = lost.key;

-- name: TouchLiveClosures :many
-- Rows younger than ten minutes keep their age, since GC cuts off by days.
-- Locking in byte order stops overlapping callers from deadlocking, and waits
-- for a GC delete in flight.
WITH live AS (
    SELECT
        c.key,
        c.updated_at
    FROM closures AS c
    INNER JOIN objects AS o ON o.key = c.key
    WHERE c.key = any($1::varchar []) AND o.deleted_at IS NULL
    ORDER BY c.key COLLATE "C"
    FOR UPDATE OF c
),

touched AS (
    UPDATE closures AS c
    SET updated_at = timezone('UTC', now())
    FROM live
    WHERE c.key = live.key AND live.updated_at < timezone('UTC', now()) - interval '10 minutes'
)

SELECT key FROM live;

-- name: CommitPendingClosure :one
SELECT commit_pending_closure($1::bigint)::bigint;

-- name: RegisterCompletedObject :execrows
-- Records an uploaded object before its push commits, so a later push is not
-- asked for it again if this one dies. Only while the push has its pending
-- row: that row kept the sweep away since before the upload.
INSERT INTO objects (key, refs, size)
SELECT
    po.key,
    po.refs,
    po.size
FROM pending_objects AS po
WHERE po.key = sqlc.arg(key)::varchar AND po.pending_closure_id = sqlc.arg(pending_closure_id)::bigint
ON CONFLICT (key) DO UPDATE SET
    -- A tombstoned object was uploaded again, as in commit_pending_closure.
    refs = CASE
        WHEN objects.deleted_at IS NOT NULL THEN ARRAY(
            SELECT DISTINCT r
            FROM unnest(objects.refs || excluded.refs) AS r
            WHERE r NOT LIKE 'nar/%' OR r = any(excluded.refs)
        )
        ELSE ARRAY(SELECT DISTINCT unnest(objects.refs || excluded.refs))
    END,
    size = coalesce(objects.size, excluded.size),
    deleted_at = NULL,
    first_deleted_at = NULL;

-- name: CleanupPendingClosures :execrows
-- Pass the cutoff that GetOldMultipartUploads used. Closures in keep are left
-- alone because one of their uploads could not be aborted.
WITH cutoff_time AS (
    SELECT sqlc.arg(cutoff)::timestamp AS time
),

-- Skips closures being committed, which hold their row.
old_closures AS (
    SELECT id
    FROM pending_closures, cutoff_time
    WHERE started_at < cutoff_time.time
      AND NOT (id = any(sqlc.arg(keep)::bigint []))
    FOR UPDATE OF pending_closures SKIP LOCKED
),

-- Insert pending objects into objects table if they don't already exist
-- We mark them as deleted so they can be cleaned up later.
-- Byte order avoids deadlocks and is faster.
inserted_objects AS (
    INSERT INTO objects (key, refs, deleted_at, first_deleted_at)
    SELECT
        po.key,
        po.refs,
        cutoff_time.time,
        cutoff_time.time
    FROM pending_objects AS po
    JOIN old_closures oc ON po.pending_closure_id = oc.id, cutoff_time
    ORDER BY po.key COLLATE "C"
    ON CONFLICT (key) DO NOTHING
    RETURNING key
),

-- Delete pending objects that were inserted into the objects table
deleted_pending_objects AS (
    DELETE FROM pending_objects
    USING old_closures
    WHERE pending_objects.pending_closure_id = old_closures.id
    RETURNING pending_closure_id
),

deleted_receipts AS (
    DELETE FROM commit_receipts
    USING cutoff_time
    WHERE commit_receipts.committed_at < cutoff_time.time
)

-- Delete pending closures older than the specified interval
-- This will cascade to pending_objects
DELETE FROM pending_closures
USING old_closures
WHERE pending_closures.id = old_closures.id;

-- name: GetClosure :one
SELECT updated_at FROM closures
WHERE key = $1 LIMIT 1;

-- name: GetClosureObjects :many
-- Return objects reachable from the given closure key
WITH RECURSIVE closure_reach AS (
    -- Start with the provided closure key
    SELECT o.key, o.refs 
    FROM objects o
    WHERE o.key = $1
    UNION
    -- Recursively add all referenced objects
    SELECT o.key, o.refs 
    FROM objects o
    INNER JOIN closure_reach cr ON o.key = ANY(cr.refs)
)
SELECT DISTINCT key FROM closure_reach;

-- name: LockOldClosures :many
-- Lock the old closures that have no pin until the transaction ends.
-- Closures that a pin request is locking are skipped. Waiting for them would
-- delete a closure right after it got pinned.
-- What a pin pointed at before stays while it is readable.
SELECT c.key FROM closures AS c
WHERE c.updated_at < sqlc.arg(cutoff)
  AND c.key NOT IN (SELECT narinfo_key FROM pins)
  AND c.key NOT IN (
      SELECT p.previous_narinfo_key FROM pins AS p
      WHERE p.previous_narinfo_key IS NOT NULL
        AND p.moved_at > now() - sqlc.arg(grace)::interval
  )
ORDER BY c.key COLLATE "C"
FOR UPDATE SKIP LOCKED;

-- name: DeleteUnpinnedClosures :execrows
-- Delete the locked closures unless they are pinned by now. This statement
-- sees pins that committed after the lock query ran. Without the check, such
-- a pin would make the delete fail on the foreign key.
DELETE FROM closures
WHERE key = any(sqlc.arg(keys)::varchar [])
  AND key NOT IN (SELECT narinfo_key FROM pins)
  AND key NOT IN (
      SELECT p.previous_narinfo_key FROM pins AS p
      WHERE p.previous_narinfo_key IS NOT NULL
        AND p.moved_at > now() - sqlc.arg(grace)::interval
  );

-- name: DeleteObjects :exec
DELETE FROM objects
WHERE key = any($1::varchar []);

-- name: DeleteClaims :exec
DELETE FROM publish_claims
WHERE key = any($1::varchar []);

-- name: ClaimNarinfos :one
SELECT claim_narinfos(
    sqlc.arg(push_id)::bigint, sqlc.arg(keys)::varchar [], sqlc.arg(nar_keys)::varchar [], sqlc.arg(narinfos)::jsonb [],
    sqlc.arg(in_transaction)::boolean
)::jsonb;

-- name: InsertMultipartUpload :exec
INSERT INTO multipart_uploads (pending_closure_id, object_key, upload_id)
VALUES ($1, $2, $3);

-- name: GetOldMultipartUploads :many
SELECT upload_id, object_key, pending_closure_id
FROM multipart_uploads mu
JOIN pending_closures pc ON mu.pending_closure_id = pc.id
WHERE pc.started_at < sqlc.arg(cutoff)::timestamp;

-- name: DeleteMultipartUpload :exec
DELETE FROM multipart_uploads
WHERE upload_id = $1;

-- name: GetMultipartUpload :one
SELECT pending_closure_id, object_key, upload_id
FROM multipart_uploads
WHERE upload_id = $1 AND object_key = $2;

-- name: MarkStaleObjects :execrows
WITH RECURSIVE ct AS (
    SELECT timezone('UTC', now()) AS now
),
-- A pending push needs what its rows reference and what its roots reach.
roots AS (
    SELECT key FROM closures
    UNION
    SELECT key FROM pending_objects
    UNION
    SELECT unnest(refs) FROM pending_objects
    UNION
    SELECT unnest(roots || key) FROM pending_closures
),
-- Everything a root reaches. Only keys are carried along.
reachable_objects AS (
    SELECT key::varchar FROM roots
    UNION
    SELECT ref
    FROM reachable_objects AS ro
    INNER JOIN objects AS o ON ro.key = o.key
    CROSS JOIN LATERAL unnest(o.refs) AS ref
),
stale_objects AS (
    SELECT o.key
    FROM objects AS o, ct
    WHERE
        NOT EXISTS (
            SELECT 1
            FROM reachable_objects ro
            WHERE ro.key = o.key
        )
        AND NOT EXISTS (
            SELECT 1
            FROM pending_objects AS po
            WHERE po.key = o.key
        )
        -- Live objects, and tombstoned ones no later mark has seen yet.
        AND (o.deleted_at IS NULL OR o.deleted_at = o.first_deleted_at)
    ORDER BY o.key COLLATE "C"  -- lock in key order, like commit_pending_closure
    FOR NO KEY UPDATE
)
-- deleted_at moves past first_deleted_at when a later mark finds a tombstoned
-- object still unreachable. The sweep deletes only those: a push that
-- committed during the first mark is a root of the second.
UPDATE objects
SET
    -- A verifying push may have tombstoned the row after this statement began.
    deleted_at = GREATEST(ct.now, first_deleted_at),
    first_deleted_at = COALESCE(first_deleted_at, ct.now)
FROM stale_objects, ct
WHERE objects.key = stale_objects.key;

-- name: LockObjectsReadyForDeletion :many
-- Objects two marks found unreachable, past the grace period, row-locked until the caller's
-- transaction ends. Rows a push transaction holds are skipped; the push is
-- about to treat them as present. Keyset-paginated on key.
SELECT key
FROM objects
WHERE first_deleted_at IS NOT NULL
  AND deleted_at > first_deleted_at
  AND first_deleted_at <= timezone('UTC', now()) - interval '1 second' * sqlc.arg(grace_period_seconds)::int
  AND key > sqlc.arg(after_key)::varchar
  AND NOT EXISTS (
      SELECT 1
      FROM pending_objects AS po
      WHERE po.key = objects.key
  )
ORDER BY key
LIMIT sqlc.arg(limit_count)
FOR UPDATE SKIP LOCKED;

-- name: GetKeysNotPending :many
-- Rechecks on a fresh snapshot, after the sweep holds the rows: a push may
-- have committed its pending rows since the sweep's query took its snapshot.
SELECT key FROM objects
WHERE key = any(sqlc.arg(keys)::varchar [])
  AND NOT EXISTS (SELECT 1 FROM pending_objects AS po WHERE po.key = objects.key);

-- name: GetClosureForShare :one
-- Lock the closure row so concurrent GC cannot delete it between the
-- existence check and the pin upsert.
SELECT updated_at FROM closures
WHERE key = $1 LIMIT 1
FOR SHARE;

-- name: UpsertPin :exec
-- Create or update a pin. Updates the narinfo_key, store_path, and updated_at if the pin already exists.
-- Sets previous_narinfo_key and moved_at only when narinfo_key changes.
INSERT INTO pins (name, narinfo_key, store_path, created_at, updated_at)
VALUES ($1, $2, $3, now(), now())
ON CONFLICT (name) DO UPDATE SET
    narinfo_key = EXCLUDED.narinfo_key,
    store_path = EXCLUDED.store_path,
    previous_narinfo_key = CASE
        WHEN pins.narinfo_key != EXCLUDED.narinfo_key THEN pins.narinfo_key
        ELSE pins.previous_narinfo_key
    END,
    moved_at = CASE
        WHEN pins.narinfo_key != EXCLUDED.narinfo_key THEN now()
        ELSE pins.moved_at
    END,
    updated_at = now();

-- name: GetPin :one
SELECT name, narinfo_key, store_path, created_at, updated_at
FROM pins
WHERE name = $1;

-- name: DeletePin :exec
DELETE FROM pins
WHERE name = $1;

-- name: ListPins :many
SELECT name, narinfo_key, store_path, created_at, updated_at
FROM pins
ORDER BY name;

-- name: GetReadablePinTargets :many
-- What the pins matching the LIKE patterns point at, and what they pointed
-- at before, while the grace period of the move lasts.
SELECT p.narinfo_key
FROM pins AS p
WHERE p.name LIKE ANY(sqlc.arg(patterns)::varchar [])
UNION
SELECT p.previous_narinfo_key::varchar
FROM pins AS p
WHERE
    p.name LIKE ANY(sqlc.arg(patterns)::varchar [])
    AND p.previous_narinfo_key IS NOT NULL
    AND p.moved_at > now() - sqlc.arg(grace)::interval;

-- name: GetReachableKeys :many
WITH RECURSIVE reach (key) AS (
    SELECT sqlc.arg(key)::varchar
    UNION
    SELECT ref
    FROM reach
    INNER JOIN objects AS o ON reach.key = o.key
    CROSS JOIN LATERAL unnest(o.refs) AS ref
)

SELECT reach.key::varchar
FROM reach;
