package server_test

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"

	"github.com/Mic92/niks3/server/pg"
)

// Concurrent commits of closures that share objects must not deadlock.
func TestConcurrentCommitsSharingObjectsDoNotDeadlock(t *testing.T) {
	t.Parallel()

	service := createTestService(t)
	defer service.Close()

	ctx := t.Context()
	q := pg.New(service.Pool)

	const (
		sharedObjects = 3000
		closures      = 4
	)

	keys := make([]string, sharedObjects)
	for i := range keys {
		keys[i] = fmt.Sprintf("nar/%052d.nar.zst", i)
	}

	ids := make([]int64, 0, closures)

	for i := range closures {
		hash := strings.Repeat(string(rune('a'+i)), 32)

		pc, err := q.InsertPendingClosure(ctx, hash+".narinfo")
		ok(t, err)

		// A different heap order per closure.
		rows := make([]pg.InsertPendingObjectsParams, 0, sharedObjects+1)
		rows = append(rows, pg.InsertPendingObjectsParams{PendingClosureID: pc.ID, Key: hash + ".narinfo", Refs: keys})

		for _, j := range rand.Perm(sharedObjects) { //nolint:gosec // shuffling test data
			rows = append(rows, pg.InsertPendingObjectsParams{PendingClosureID: pc.ID, Key: keys[j], Refs: []string{}})
		}

		_, err = q.InsertPendingObjects(ctx, rows)
		ok(t, err)

		ids = append(ids, pc.ID)
	}

	var wg sync.WaitGroup

	errs := make(chan error, closures)

	for _, id := range ids {
		wg.Go(func() { errs <- commitErr(q.CommitPendingClosure(ctx, id)) })
	}

	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Errorf("concurrent commit failed: %v", err)
		}
	}
}

// A verifying push tombstones the objects S3 lost in byte order, as a commit
// locks them, so the two cannot deadlock. The rows lie in the table, and are
// given, last key first. While another transaction holds the last key, the
// tombstoning waits for it with every lower key locked.
func TestLostMarksLockInByteOrder(t *testing.T) {
	t.Parallel()

	service := createTestService(t)
	defer service.Close()

	ctx := t.Context()

	const letters = "gfdcba"

	keys := make([]string, 0, len(letters))
	lost := make([]map[string]string, 0, len(letters))

	for _, c := range letters {
		key := "nar/" + strings.Repeat(string(c), 52) + ".nar.zst"
		keys = append(keys, key)
		lost = append(lost, map[string]string{"key": key})

		_, err := service.Pool.Exec(ctx, `INSERT INTO objects (key, refs) VALUES ($1, '{}')`, key)
		ok(t, err)
	}

	encoded, err := json.Marshal(lost)
	ok(t, err)

	holder, err := service.Pool.Begin(ctx)
	ok(t, err)

	defer func() { _ = holder.Rollback(ctx) }()

	last := keys[0]

	_, err = holder.Exec(ctx, `SELECT 1 FROM objects WHERE key = $1 FOR UPDATE`, last)
	ok(t, err)

	done := make(chan error, 1)

	go func() { done <- pg.New(service.Pool).MarkLostObjects(ctx, pg.MarkLostObjectsParams{Objects: encoded}) }()

	waitForLockWaiter(t, service)

	for _, lower := range keys[1:] {
		probe, err := service.Pool.Begin(ctx)
		ok(t, err)

		_, err = probe.Exec(ctx, `SELECT 1 FROM objects WHERE key = $1 FOR UPDATE NOWAIT`, lower)
		_ = probe.Rollback(ctx)

		if err == nil {
			t.Errorf("tombstoning waits for %s without holding %s", last, lower)
		}
	}

	ok(t, holder.Rollback(ctx))
	ok(t, <-done)
}

// A verifying push read a row with one set of refs. While the tombstoning
// waits for that row, another transaction gives it other refs and commits.
// The row no longer has the refs the push read, so it stays live.
func TestLostMarksCheckRefsAfterTheyWaited(t *testing.T) {
	t.Parallel()

	service := createTestService(t)
	defer service.Close()

	ctx := t.Context()

	key := strings.Repeat("a", 32) + ".narinfo"
	readNar := "nar/" + strings.Repeat("1", 52) + ".nar.zst"
	laterNar := "nar/" + strings.Repeat("2", 52) + ".nar.zst"

	_, err := service.Pool.Exec(ctx, `INSERT INTO objects (key, refs) VALUES ($1, $2)`, key, []string{readNar})
	ok(t, err)

	encoded, err := json.Marshal([]map[string]any{{"key": key, "refs": []string{readNar}}})
	ok(t, err)

	holder, err := service.Pool.Begin(ctx)
	ok(t, err)

	defer func() { _ = holder.Rollback(ctx) }()

	_, err = holder.Exec(ctx, `UPDATE objects SET refs = $2 WHERE key = $1`, key, []string{laterNar})
	ok(t, err)

	done := make(chan error, 1)

	go func() { done <- pg.New(service.Pool).MarkLostObjects(ctx, pg.MarkLostObjectsParams{Objects: encoded}) }()

	waitForLockWaiter(t, service)

	ok(t, holder.Commit(ctx))
	ok(t, <-done)

	if n := countRows(t, service, `SELECT count(*) FROM objects WHERE key = $1 AND deleted_at IS NULL`, key); n != 1 {
		t.Errorf("row %s got other refs while the tombstoning waited for it, and was tombstoned all the same", key)
	}
}
