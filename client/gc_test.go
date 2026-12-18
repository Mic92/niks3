package client_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Mic92/niks3/api"
	"github.com/Mic92/niks3/client"
)

// Behind a load balancer the polls can reach a replica without the task. It
// reports the run while the lock is held and answers 404 afterwards, which the
// client must take as the end of the run.
func TestRunGarbageCollection_FinishedOnAnotherReplica(t *testing.T) {
	t.Parallel()

	var polls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodDelete && r.URL.Path == "/api/closures":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			writeStatus(t, w, api.GCTaskStatus{State: api.GCTaskStateRunning, Phase: api.GCTaskPhaseCleanupOldClosures})
		case r.Method == http.MethodGet && r.URL.Path == "/api/gc/status":
			if polls.Add(1) == 1 {
				w.Header().Set("Content-Type", "application/json")
				writeStatus(t, w, api.GCTaskStatus{State: api.GCTaskStateRunning, Phase: api.GCTaskPhaseOtherReplica})

				return
			}

			http.Error(w, "no garbage collection has run yet", http.StatusNotFound)
		default:
			http.Error(w, "unexpected request "+r.URL.Path, http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	c, err := client.NewTestClientForServer(srv.URL)
	if err != nil {
		t.Fatal(err)
	}

	c.GCPollInterval = time.Millisecond

	stats, err := c.RunGarbageCollection(t.Context(), "0s", "", false)
	if err != nil {
		t.Fatalf("RunGarbageCollection: %v", err)
	}

	if stats == nil {
		t.Fatal("no stats returned")
	}

	if n := polls.Load(); n != 2 {
		t.Errorf("polled %d times, want 2", n)
	}
}

// A 404 after a run seen on this replica is still an error.
func TestRunGarbageCollection_NotFoundAfterLocalRun(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			writeStatus(t, w, api.GCTaskStatus{State: api.GCTaskStateRunning, Phase: api.GCTaskPhaseCleanupOldClosures})

			return
		}

		http.Error(w, "no garbage collection has run yet", http.StatusNotFound)
	}))
	defer srv.Close()

	c, err := client.NewTestClientForServer(srv.URL)
	if err != nil {
		t.Fatal(err)
	}

	c.GCPollInterval = time.Millisecond

	if _, err := c.RunGarbageCollection(t.Context(), "0s", "", false); err == nil {
		t.Fatal("a 404 after a run seen on this replica must be an error")
	}
}

func writeStatus(t *testing.T, w http.ResponseWriter, status api.GCTaskStatus) {
	t.Helper()

	if err := json.NewEncoder(w).Encode(status); err != nil {
		t.Errorf("writing status: %v", err)
	}
}
