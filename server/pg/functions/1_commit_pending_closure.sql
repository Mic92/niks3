-- +goose up

-- +goose statementbegin
-- Returns the number of pending objects it folded in. The return type changed
-- from void, which CREATE OR REPLACE cannot do.
DROP FUNCTION IF EXISTS commit_pending_closure(bigint);

CREATE FUNCTION commit_pending_closure(closure_id bigint)
RETURNS bigint AS $$
DECLARE
    closure_key VARCHAR;
    now timestamp without time zone := timezone('UTC', now());
    folded bigint;
BEGIN
    -- Lock the pending closure so the cleanup cannot delete its rows mid-commit.
    SELECT key INTO closure_key
    FROM pending_closures WHERE id = closure_id
    FOR UPDATE;

    if closure_key is null then
        IF EXISTS (SELECT 1 FROM commit_receipts WHERE pending_closure_id = closure_id) THEN
            RETURN 0;
        END IF;

        RAISE EXCEPTION 'Closure does not exist: id=%', closure_id;
    end if;

    -- Commit the pending closure
    INSERT INTO closures (updated_at, key)
    VALUES (now, closure_key)
    ON CONFLICT (key)
    DO UPDATE SET updated_at = now;

    -- Commit the pending objects. Byte order avoids deadlocks and is faster.
    INSERT INTO objects (key, refs, size)
    SELECT key, refs, size FROM pending_objects
    WHERE pending_closure_id = closure_id
    ORDER BY key COLLATE "C"
    ON CONFLICT (key)
    DO UPDATE SET
        -- A tombstoned object was uploaded again and gets the new references.
        -- It keeps its old ones but NARs: a build log or realisation the push
        -- did not have is still referenced by nothing else.
        -- A live one keeps its own and gains the new ones. Its file was not
        -- uploaded again, so a narinfo keeps the one NAR it names.
        refs = CASE
            WHEN objects.deleted_at IS NOT NULL THEN ARRAY(
                SELECT DISTINCT r
                FROM unnest(objects.refs || EXCLUDED.refs) AS r
                WHERE r NOT LIKE 'nar/%' OR r = any(EXCLUDED.refs)
            )
            ELSE ARRAY(
                SELECT DISTINCT r
                FROM unnest(objects.refs || EXCLUDED.refs) AS r
                WHERE r NOT LIKE 'nar/%' OR r = any(objects.refs) OR NOT EXISTS (
                    SELECT 1 FROM unnest(objects.refs) AS own WHERE own LIKE 'nar/%'
                )
            )
        END,
        -- Keep an existing size; set it only when currently unknown.
        size = COALESCE(objects.size, EXCLUDED.size),
        -- Resurrect previously tombstoned objects
        deleted_at = NULL,
        first_deleted_at = NULL
    -- most rows are live already; the conflict still locks them
    WHERE objects.deleted_at IS NOT NULL
        OR NOT (objects.refs @> EXCLUDED.refs)
        OR (objects.size IS NULL AND EXCLUDED.size IS NOT NULL);

    -- The committed objects now say which build the cache serves.
    DELETE FROM publish_claims
    WHERE key IN (SELECT key FROM pending_objects WHERE pending_closure_id = closure_id);

    -- Delete the pending objects
    DELETE FROM pending_objects WHERE pending_closure_id = closure_id;
    GET DIAGNOSTICS folded = ROW_COUNT;

    -- Delete the pending closure
    DELETE FROM pending_closures WHERE id = closure_id;

    INSERT INTO commit_receipts (pending_closure_id, committed_at) VALUES (closure_id, now);

    RETURN folded;
END;
$$ LANGUAGE plpgsql;
-- +goose statementend
