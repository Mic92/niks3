package server_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Mic92/niks3/api"
	"github.com/Mic92/niks3/server"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// unlockHook runs before the service frees an advisory lock.
type unlockHook func()

func (h unlockHook) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.Contains(data.SQL, "pg_advisory_unlock") {
		h()
	}

	return ctx
}

func (unlockHook) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// A run is reported finished only once it has freed the lock, so a run
// started on that report takes the lock.
func TestGCReportsFinishedAfterFreeingLock(t *testing.T) {
	t.Parallel()

	service := createTestService(t)
	defer service.Close()

	atUnlock := make(chan api.GCTaskState, 1)

	traceQueries(t, service, unlockHook(func() {
		status, _ := service.GCTasks.Get()
		atUnlock <- status.State
	}))

	collectGarbage(t, service)

	if state := <-atUnlock; state != api.GCTaskStateRunning {
		t.Errorf("the run was reported %s before it freed the GC lock", state)
	}
}

// TestGCAdvisoryLockBlocksConcurrentRun checks GC fails fast when another
// instance already holds the advisory lock.
func TestGCAdvisoryLockBlocksConcurrentRun(t *testing.T) {
	t.Parallel()

	service := createTestService(t)
	defer service.Close()

	ctx := t.Context()

	// Hold the lock on a dedicated connection to simulate another instance.
	conn, err := service.Pool.Acquire(ctx)
	ok(t, err)

	defer conn.Release()

	var acquired bool

	err = conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", server.GCAdvisoryLockKey).Scan(&acquired)
	ok(t, err)

	if !acquired {
		t.Fatal("expected to acquire GC advisory lock for the simulated peer")
	}

	defer func() {
		_, err := conn.Exec(ctx, "SELECT pg_advisory_unlock($1)", server.GCAdvisoryLockKey)
		ok(t, err)
	}()

	// A replica without a task reports the peer's run while the lock is held.
	statusReq := func() *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		service.GCStatusHandler(w, httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/gc/status", nil))

		return w
	}

	w := statusReq()
	if w.Code != http.StatusOK {
		t.Fatalf("status while a peer holds the lock: %d %s", w.Code, w.Body.String())
	}

	var remote api.GCTaskStatus
	ok(t, json.Unmarshal(w.Body.Bytes(), &remote))

	if remote.State != api.GCTaskStateRunning || remote.Phase != api.GCTaskPhaseOtherReplica {
		t.Fatalf("status while a peer holds the lock = %+v, want running on another replica", remote)
	}

	// GC must not proceed while the lock is held elsewhere.
	status := service.RunGCForTest(720*time.Hour, 6*time.Hour, false)

	if status.State != api.GCTaskStateFailed {
		t.Fatalf("expected GC to fail while advisory lock is held, got state %q", status.State)
	}

	if !strings.Contains(status.Error, "already running") {
		t.Fatalf("expected lock-held error, got %q", status.Error)
	}

	// With no task and no lock there is nothing to report.
	service.GCTasks = server.NewGCTaskStore()

	_, err = conn.Exec(ctx, "SELECT pg_advisory_unlock($1)", server.GCAdvisoryLockKey)
	ok(t, err)

	if w := statusReq(); w.Code != http.StatusNotFound {
		t.Fatalf("status with no task and no lock: %d %s", w.Code, w.Body.String())
	}

	// Re-take the lock so the deferred unlock has something to release.
	err = conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", server.GCAdvisoryLockKey).Scan(&acquired)
	ok(t, err)

	// A replica that cannot check the lock must not answer 404.
	unreachable, err := pgxpool.New(ctx, "postgres:///niks3?host=/nonexistent&connect_timeout=1")
	ok(t, err)

	defer unreachable.Close()

	blind := &server.Service{Pool: unreachable, GCTasks: server.NewGCTaskStore()}
	w = httptest.NewRecorder()
	blind.GCStatusHandler(w, httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/gc/status", nil))

	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("status when the lock cannot be checked: %d %s, want 503", w.Code, w.Body.String())
	}
}
