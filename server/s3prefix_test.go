package server_test

import (
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Mic92/niks3/client"
	"github.com/Mic92/niks3/server/oidc"
	minio "github.com/minio/minio-go/v7"
)

func TestS3Prefix(t *testing.T) {
	t.Parallel()

	const prefix = "caches/nix"

	service := createTestServiceWithAuth(t, testAuthToken)
	defer service.Close()

	service.S3Prefix = prefix

	ctx := t.Context()
	ok(t, service.InitializeBucket(ctx))

	mux := http.NewServeMux()
	registerTestHandlers(mux, service)
	mux.HandleFunc("POST /api/pins/{name}", service.RequireScope(oidc.ScopeWrite, service.CreatePinHandler))
	mux.HandleFunc("DELETE /api/closures", service.RequireScope(oidc.ScopeWrite, service.CleanupClosuresOlder))
	mux.HandleFunc("GET /api/gc/status", service.RequireScope(oidc.ScopeWrite, service.GCStatusHandler))
	mux.HandleFunc("/{path...}", service.ReadProxyHandler)

	ts := httptest.NewServer(mux)
	defer ts.Close()

	nixEnv := setupIsolatedNixStore(t)

	file := filepath.Join(t.TempDir(), "file.txt")
	ok(t, os.WriteFile(file, []byte("content under a prefix"), 0o600))

	storePath := nixStoreAdd(t, nixEnv, file)
	ok(t, pushToServer(ctx, ts.URL, testAuthToken, []string{storePath}, nixEnv))

	c, err := client.NewClient(ctx, ts.URL, testAuthToken)
	ok(t, err)
	ok(t, c.CreatePin(ctx, "myapp", storePath))

	hash, _, _ := strings.Cut(filepath.Base(storePath), "-")
	narinfo := hash + ".narinfo"

	keys := func() map[string]bool {
		found := map[string]bool{}

		for obj := range service.MinioClient.ListObjects(ctx, service.Bucket, minio.ListObjectsOptions{Recursive: true}) {
			ok(t, obj.Err)

			found[obj.Key] = true
		}

		return found
	}

	stored := keys()
	for key := range stored {
		if !strings.HasPrefix(key, prefix+"/") {
			t.Errorf("object %q is outside the prefix", key)
		}
	}

	for _, key := range []string{narinfo, "pins/myapp", "nix-cache-info"} {
		if !stored[prefix+"/"+key] {
			t.Errorf("object %q is missing: %v", key, stored)
		}
	}

	resp, err := http.Get(ts.URL + "/" + narinfo) //nolint:noctx // test server
	ok(t, err)
	ok(t, resp.Body.Close())

	if resp.StatusCode != http.StatusOK {
		t.Errorf("reading the narinfo: status %d", resp.StatusCode)
	}

	service.AbortIncompleteUploadsDays = 2
	service.EnsureAbortUploadsRule(ctx)

	cfg, err := service.MinioClient.GetBucketLifecycle(ctx, service.Bucket)
	ok(t, err)

	ruleID := fmt.Sprintf("niks3-abort-incomplete-multipart-uploads-%x", sha256.Sum256([]byte(prefix)))
	if len(cfg.Rules) != 1 || cfg.Rules[0].ID != ruleID || cfg.Rules[0].RuleFilter.Prefix != prefix+"/nar/" {
		t.Errorf("abort rule is not limited to the prefix: %+v", cfg.Rules)
	}

	// The pin holds the closure. Without it the collection removes the objects.
	_, err = service.Pool.Exec(ctx, "DELETE FROM pins")
	ok(t, err)

	_, err = c.RunGarbageCollection(ctx, "0s", "0s", true)
	ok(t, err)

	if keys()[prefix+"/"+narinfo] {
		t.Errorf("the collection left the narinfo in the bucket")
	}

	var rows int
	ok(t, service.Pool.QueryRow(ctx, "SELECT count(*) FROM objects WHERE key = $1", narinfo).Scan(&rows))

	if rows != 0 {
		t.Errorf("the collection left the row of the narinfo")
	}
}
