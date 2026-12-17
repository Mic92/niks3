package server_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/Mic92/niks3/api"
	"github.com/Mic92/niks3/server"
	"github.com/Mic92/niks3/server/pg"
	"github.com/Mic92/niks3/server/signing"
	"github.com/klauspost/compress/zstd"
	"github.com/minio/minio-go/v7"
)

// A build is one worker's result for a derivation: the same narinfo keys as
// any other build of it, with NARs of its own.
type build struct {
	outputs []string // store path hashes
	nars    []string
}

func newBuild(drv, worker int, outputs int) build {
	var bld build

	for out := range outputs {
		bld.outputs = append(bld.outputs, fmt.Sprintf("%030d%02d", drv, out))
		bld.nars = append(bld.nars, fmt.Sprintf("nar/%048d%02d%02d.nar.zst", drv, worker, out))
	}

	return bld
}

func (bld build) keys() []string {
	keys := make([]string, 0, len(bld.outputs))
	for _, hash := range bld.outputs {
		keys = append(keys, hash+".narinfo")
	}

	return keys
}

func (bld build) push(t *testing.T, service *server.Service) string {
	t.Helper()

	objects := make([]map[string]any, 0, 2*len(bld.outputs))
	for out, hash := range bld.outputs {
		objects = append(objects,
			map[string]any{"key": hash + ".narinfo", "type": "narinfo", "refs": []string{bld.nars[out]}},
			map[string]any{"key": bld.nars[out], "type": "nar", "refs": []string{}})
	}

	return createPush(t, service, bld.keys(), objects).ID
}

// sign returns the NAR each narinfo key is or is to be published with.
func (bld build) sign(t *testing.T, service *server.Service, id string) map[string]string {
	t.Helper()

	return bld.signAs(t, service, id, true)
}

func (bld build) signAs(t *testing.T, service *server.Service, id string, claim bool) map[string]string {
	t.Helper()

	narinfos := map[string]any{}
	for out, hash := range bld.outputs {
		narinfos[hash+".narinfo"] = map[string]any{
			"store_path":  "/nix/store/" + hash + "-test",
			"url":         bld.nars[out],
			"compression": "zstd",
			"nar_hash":    "sha256:" + strings.Repeat("0", 52),
			"nar_size":    1000,
			"references":  []string{},
		}
	}

	body, err := json.Marshal(map[string]any{"narinfos": narinfos, "claim": claim})
	ok(t, err)

	rr := testRequest(t, &TestRequest{
		method:     "POST",
		path:       "/api/pushes/" + id + "/sign",
		body:       body,
		handler:    service.SignNarinfosHandler,
		pathValues: map[string]string{"id": id},
	})

	var signed struct {
		Claimed   map[string]server.NarinfoMetadata `json:"claimed"`
		Published map[string]string                 `json:"published"`
	}

	ok(t, json.Unmarshal(rr.Body.Bytes(), &signed))

	published := map[string]string{}
	for out, hash := range bld.outputs {
		published[hash+".narinfo"] = bld.nars[out]
	}

	for key, narinfo := range signed.Claimed {
		if len(narinfo.Signatures) != 1 {
			t.Errorf("claimed narinfo %s has signatures %v, want one", key, narinfo.Signatures)
		}

		published[key] = narinfo.URL
	}

	maps.Copy(published, signed.Published)

	return published
}

func claimService(t *testing.T) *server.Service {
	t.Helper()

	service := createTestService(t)

	key, err := signing.ParseKey(testSigningSecret)
	ok(t, err)

	service.SigningKeys = []signing.Signer{key}

	return service
}

func collectGarbage(t *testing.T, service *server.Service) {
	t.Helper()

	testRequest(t, &TestRequest{
		method:  "DELETE",
		path:    "/api/closures?older-than=1000h&failed-uploads-older-than=0s&force=true",
		handler: service.CleanupClosuresOlder,
	})

	if status := waitForGC(t, service); status.State != api.GCTaskStateSucceeded {
		t.Fatalf("garbage collection ended as %s", status.State)
	}
}

// Two workers built the same derivation with different results. The cache
// publishes the first one, and the second push ends up referring to it.
func TestClaim_SecondBuildPublishesTheFirst(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	first, second := newBuild(1, 1, 2), newBuild(1, 2, 2)
	firstID, secondID := first.push(t, service), second.push(t, service)

	won := first.sign(t, service, firstID)
	for out, key := range first.keys() {
		if won[key] != first.nars[out] {
			t.Fatalf("first build was told to publish %v", won)
		}
	}

	lost := second.sign(t, service, secondID)
	for out, key := range first.keys() {
		if lost[key] != first.nars[out] {
			t.Fatalf("second build was told to publish %v, want the first build's %v", lost, first.nars)
		}
	}

	// A client from before claims would not know what to do with one.
	former := newBuild(1, 3, 2)
	if told := former.signAs(t, service, former.push(t, service), false); told[former.keys()[0]] != former.nars[0] {
		t.Fatalf("a client that did not ask to claim was told to publish %v", told)
	}

	again := first.sign(t, service, firstID)
	if again[first.keys()[0]] != first.nars[0] {
		t.Fatalf("repeated sign of the first build was told to publish %v", again)
	}

	// The first push never commits. Its NARs must outlive it.
	completePush(t, service, secondID)
	collectGarbage(t, service)

	for _, nar := range first.nars {
		if n := countRows(t, service, `SELECT count(*) FROM objects WHERE key = $1 AND deleted_at IS NULL`, nar); n != 1 {
			t.Errorf("published NAR %s was collected", nar)
		}
	}

	for _, nar := range second.nars {
		if n := countRows(t, service, `SELECT count(*) FROM objects WHERE key = $1`, nar); n != 0 {
			t.Errorf("NAR %s of the losing build was kept", nar)
		}
	}
}

// Whatever the order, all workers publish the outputs of one build.
func TestClaim_RacingBuildsAgree(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	const workers = 8

	for drv := range 10 {
		var (
			wg        sync.WaitGroup
			published [workers]map[string]string
		)

		for wrk := range workers {
			bld := newBuild(drv, wrk, 3)
			id := bld.push(t, service)

			wg.Go(func() { published[wrk] = bld.sign(t, service, id) })
		}

		wg.Wait()

		from := -1

		for wrk := range workers {
			if published[wrk][newBuild(drv, wrk, 3).keys()[0]] == newBuild(drv, wrk, 3).nars[0] {
				from = wrk
			}
		}

		if from < 0 {
			t.Fatalf("drv %d: nobody won: %v", drv, published)
		}

		want := newBuild(drv, from, 3)
		for wrk := range workers {
			for out, key := range want.keys() {
				if published[wrk][key] != want.nars[out] {
					t.Fatalf("drv %d: worker %d publishes %v, worker %d won with %v", drv, wrk, published[wrk], from, want.nars)
				}
			}
		}
	}
}

// A build whose push died is collected. The next build takes its place, and
// the narinfo the dead build had published is gone before that.
func TestClaim_CollectedBuildIsReplaced(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	ctx := t.Context()

	dead, next := newBuild(1, 1, 2), newBuild(1, 2, 2)

	dead.sign(t, service, dead.push(t, service))

	stale := dead.keys()[0]
	_, err := service.MinioClient.PutObject(ctx, service.Bucket, stale,
		bytes.NewReader([]byte("dead")), 4, minio.PutObjectOptions{})
	ok(t, err)

	// Marks the dead build's objects. They stay in the bucket for now.
	testRequest(t, &TestRequest{
		method:  "DELETE",
		path:    "/api/pending_closures?older-than=0s",
		handler: service.CleanupPendingClosuresHandler,
	})

	published := next.sign(t, service, next.push(t, service))
	for out, key := range next.keys() {
		if published[key] != next.nars[out] {
			t.Fatalf("next build was told to publish %v, but that build is collected", published)
		}
	}

	_, err = service.MinioClient.StatObject(ctx, service.Bucket, stale, minio.StatObjectOptions{})
	if err == nil || minio.ToErrorResponse(err).Code != minio.NoSuchKey {
		t.Fatalf("narinfo of the collected build is still served (err=%v)", err)
	}
}

// Once a push commits, the committed objects say which build the cache
// serves and the claim is gone. A push that signs later publishes nothing.
func TestClaim_CommittedBuildIsPublished(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	first, second := newBuild(1, 1, 2), newBuild(1, 2, 2)
	firstID, secondID := first.push(t, service), second.push(t, service)

	first.sign(t, service, firstID)
	completePush(t, service, firstID)

	if n := countRows(t, service, `SELECT count(*) FROM publish_claims`); n != 0 {
		t.Fatalf("%d claims left after the commit", n)
	}

	told := second.sign(t, service, secondID)
	for out, key := range first.keys() {
		if told[key] != first.nars[out] {
			t.Fatalf("second build was told %v is published, want the first build's %v", told, first.nars)
		}
	}

	if n := countRows(t, service, `SELECT count(*) FROM publish_claims`); n != 0 {
		t.Fatalf("%d claims on committed narinfos", n)
	}

	completePush(t, service, secondID)

	for out, key := range first.keys() {
		if n := countRows(t, service, `SELECT count(*) FROM objects WHERE key = $1 AND refs = $2`, key, first.nars[out:out+1]); n != 1 {
			t.Errorf("narinfo %s no longer refers to the first build's NAR alone", key)
		}
	}
}

// GC marked a committed build, and its narinfo is still in the bucket. A new
// build of the path wins, and the old narinfo is gone before it is told so.
func TestClaim_MarkedBuildIsDeletedFirst(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	ctx := t.Context()

	old, next := newBuild(1, 1, 2), newBuild(1, 2, 2)

	oldID := old.push(t, service)
	old.sign(t, service, oldID)

	for _, key := range old.keys() {
		_, err := service.MinioClient.PutObject(ctx, service.Bucket, key,
			bytes.NewReader([]byte("old")), 3, minio.PutObjectOptions{})
		ok(t, err)
	}

	completePush(t, service, oldID)

	_, err := service.Pool.Exec(ctx, `UPDATE objects SET deleted_at = timezone('UTC', now()), first_deleted_at = timezone('UTC', now())`)
	ok(t, err)

	told := next.sign(t, service, next.push(t, service))
	for out, key := range next.keys() {
		if told[key] != next.nars[out] {
			t.Fatalf("next build was told to publish %v", told)
		}

		_, err := service.MinioClient.StatObject(ctx, service.Bucket, key, minio.StatObjectOptions{})
		if err == nil || minio.ToErrorResponse(err).Code != minio.NoSuchKey {
			t.Fatalf("narinfo %s of the marked build is still served (err=%v)", key, err)
		}
	}
}

// A push that the cleanup removed cannot claim.
func TestClaim_RemovedPushClaimsNothing(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	bld := newBuild(1, 1, 1)

	_, err := pg.New(service.Pool).ClaimNarinfos(t.Context(), pg.ClaimNarinfosParams{
		PushID: 4711, Keys: bld.keys(), NarKeys: bld.nars, Narinfos: [][]byte{[]byte("{}")},
	})
	if err == nil || !strings.Contains(err.Error(), "Push does not exist") {
		t.Fatalf("claim of a removed push: err=%v", err)
	}
}

// A claim is deleted with its narinfo.
func TestClaim_CollectedWithItsObjects(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	bld := newBuild(1, 1, 1)
	bld.sign(t, service, bld.push(t, service))

	collectGarbage(t, service)

	if n := countRows(t, service, `SELECT count(*) FROM publish_claims`); n != 0 {
		t.Fatalf("%d claims left after their objects were collected", n)
	}
}

// verifyingPush creates a push of bld that asks the server to check S3.
func verifyingPush(t *testing.T, service *server.Service, bld build) server.PendingClosureResponse {
	t.Helper()

	rr := testRequest(t, &TestRequest{method: "POST", path: "/api/pushes", body: verifyingPushBody(t, bld), handler: service.CreatePushHandler})

	var resp server.PendingClosureResponse

	ok(t, json.Unmarshal(rr.Body.Bytes(), &resp))

	return resp
}

// sendPush sends a push off the test goroutine. The test checks the
// answer with pushAnswer on its own.
func sendPush(ctx context.Context, service *server.Service, body []byte) *httptest.ResponseRecorder {
	rr := httptest.NewRecorder()
	service.CreatePushHandler(rr, httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/pushes", bytes.NewReader(body)))

	return rr
}

func pushAnswer(t *testing.T, rr *httptest.ResponseRecorder) server.PendingClosureResponse {
	t.Helper()

	httpOkDepth(t, rr)

	var resp server.PendingClosureResponse

	ok(t, json.Unmarshal(rr.Body.Bytes(), &resp))

	return resp
}

func verifyingPushBody(t *testing.T, bld build) []byte {
	t.Helper()

	objects := make([]map[string]any, 0, 2*len(bld.outputs))
	for out, key := range bld.keys() {
		objects = append(objects,
			map[string]any{"key": key, "type": "narinfo", "refs": []string{bld.nars[out]}},
			map[string]any{"key": bld.nars[out], "type": "nar", "refs": []string{}})
	}

	body, err := json.Marshal(map[string]any{"roots": bld.keys(), "verify_s3": true, "objects": objects})
	ok(t, err)

	return body
}

// putObject puts a file under key into the bucket, as an upload would.
func putObject(t *testing.T, service *server.Service, key string) {
	t.Helper()

	_, err := service.MinioClient.PutObject(t.Context(), service.Bucket, key,
		bytes.NewReader([]byte("x")), 1, minio.PutObjectOptions{})
	ok(t, err)
}

// commit pushes, signs and commits bld.
func (bld build) commit(t *testing.T, service *server.Service) {
	t.Helper()

	id := bld.push(t, service)
	bld.sign(t, service, id)
	completePush(t, service, id)
}

// S3 lost the NAR of a committed build. A verifying push of another build
// is told to upload the narinfo again, so it publishes its own build, and
// the narinfo row then refers to the NAR the narinfo file names.
func TestClaim_LostBuildIsReplaced(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	lost, next := newBuild(1, 1, 1), newBuild(1, 2, 1)
	key := lost.keys()[0]

	lost.commit(t, service)
	putObject(t, service, key)

	resp := verifyingPush(t, service, next)

	if _, pending := resp.PendingObjects[key]; !pending {
		t.Fatalf("narinfo %s is not to be uploaded again: %v", key, resp.PendingObjects)
	}

	if told := next.sign(t, service, resp.ID); told[key] != next.nars[0] {
		t.Fatalf("next build was told to publish %s, but S3 lost that NAR", told[key])
	}

	completePush(t, service, resp.ID)

	if n := countRows(t, service, `SELECT count(*) FROM objects WHERE key = $1 AND refs = $2`, key, next.nars); n != 1 {
		t.Errorf("narinfo %s does not refer to the NAR it was uploaded with alone", key)
	}
}

// As above, with each upload registered before the push completes, as the
// client does.
func TestClaim_RegisteredLostBuildIsReplaced(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	lost, next := newBuild(1, 1, 1), newBuild(1, 2, 1)
	key := lost.keys()[0]

	lost.commit(t, service)
	putObject(t, service, key)

	resp := verifyingPush(t, service, next)
	if told := next.sign(t, service, resp.ID); told[key] != next.nars[0] {
		t.Fatalf("next build was told to publish %s, but S3 lost that NAR", told[key])
	}

	for _, k := range []string{next.nars[0], key} {
		body, err := json.Marshal(map[string]any{"object_key": k, "push_id": resp.ID})
		ok(t, err)
		testRequest(t, &TestRequest{method: "POST", path: "/api/uploads/complete", body: body, handler: service.CompleteUploadHandler})
	}

	completePush(t, service, resp.ID)

	if n := countRows(t, service, `SELECT count(*) FROM objects WHERE key = $1 AND refs = $2`, key, next.nars); n != 1 {
		t.Errorf("narinfo %s does not refer to the NAR it was uploaded with alone", key)
	}
}

// S3 lost the narinfo file of a build committed with its build log. A
// verifying push of another build, without the log, publishes its own. The
// narinfo still refers to the log, so GC keeps it.
func TestClaim_ReplacedNarinfoKeepsTheLog(t *testing.T) {
	t.Parallel()

	for _, registered := range []bool{false, true} {
		t.Run(fmt.Sprintf("registered=%v", registered), func(t *testing.T) {
			t.Parallel()

			service := claimService(t)
			defer service.Close()

			lost, next := newBuild(1, 1, 1), newBuild(1, 2, 1)
			key := lost.keys()[0]
			logKey := "log/" + strings.Repeat("0", 32) + "-test.drv"

			id := createPush(t, service, lost.keys(), []map[string]any{
				{"key": key, "type": "narinfo", "refs": []string{lost.nars[0], logKey}},
				{"key": lost.nars[0], "type": "nar", "refs": []string{}},
				{"key": logKey, "type": "build_log", "refs": []string{}},
			}).ID
			lost.sign(t, service, id)
			completePush(t, service, id)
			putObject(t, service, lost.nars[0])
			putObject(t, service, logKey)

			resp := verifyingPush(t, service, next)
			next.sign(t, service, resp.ID)

			if registered {
				for _, k := range []string{next.nars[0], key} {
					body, err := json.Marshal(map[string]any{"object_key": k, "push_id": resp.ID})
					ok(t, err)
					testRequest(t, &TestRequest{method: "POST", path: "/api/uploads/complete", body: body, handler: service.CompleteUploadHandler})
				}
			}

			completePush(t, service, resp.ID)
			collectGarbage(t, service)
			collectGarbage(t, service)

			if countRows(t, service, `SELECT count(*) FROM objects WHERE key = $1`, logKey) != 1 || !objectInS3(t, service, logKey) {
				t.Errorf("GC deleted the build log %s, which S3 never lost", logKey)
			}
		})
	}
}

// keptNarinfo adds a narinfo row for output out of derivation 1 that refers
// to a NAR S3 lost, that of build 1/1, and to one S3 has, which its file is
// to name. It returns the narinfo key and that NAR.
func keptNarinfo(t *testing.T, service *server.Service, out int) (string, string) {
	t.Helper()

	lost, kept := newBuild(1, 1, out+1), newBuild(1, 2, out+1)
	key, gone, served := lost.keys()[out], lost.nars[out], kept.nars[out]

	_, err := service.Pool.Exec(t.Context(), `INSERT INTO objects (key, refs) VALUES ($1, $2), ($3, '{}'), ($4, '{}')`,
		key, []string{gone, served}, gone, served)
	ok(t, err)
	putObject(t, service, served)

	return key, served
}

// A narinfo row refers to a NAR S3 lost, and to the NAR its file in S3
// names, which S3 still has. A verifying push leaves the narinfo, and drops
// the lost NAR from its refs, so that a later one reads neither again. No
// push reads S3 while it holds the recording lock.
func TestClaim_NarinfoNamingAKeptNarIsLeft(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	key, served := keptNarinfo(t, service, 0)
	gone := newBuild(1, 1, 1).nars[0]
	putTestObject(t.Context(), t, service, key, zstdCompress(t, []byte("StorePath: /nix/store/x\nURL: "+served+"\n")),
		minio.PutObjectOptions{ContentEncoding: "zstd"})

	var locked, later atomic.Bool

	var underLock, reads atomic.Int32

	beforeS3Request(t, service, func(r *http.Request) {
		if locked.Load() && r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/"+key) {
			underLock.Add(1)
		}

		if later.Load() && ((r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/"+key)) || strings.HasSuffix(r.URL.Path, "/"+gone)) {
			reads.Add(1)
		}
	})
	beforeQuery(t, service, "AwaitRecordingPushes", func() {
		if later.Load() {
			t.Error("a later verifying push waited for recording pushes")
		}

		locked.Store(true)
	})

	resp := verifyingPush(t, service, newBuild(1, 3, 1))

	if n := underLock.Load(); n != 0 {
		t.Errorf("a verifying push read narinfo %s %d times while it held the recording lock", key, n)
	}

	if _, pending := resp.PendingObjects[key]; pending {
		t.Errorf("narinfo %s is to be uploaded again, though its file names %s, which S3 has", key, served)
	}

	if n := countRows(t, service, `SELECT count(*) FROM objects WHERE key = $1 AND deleted_at IS NULL`, key); n != 1 {
		t.Errorf("narinfo %s was tombstoned, though its file names %s, which S3 has", key, served)
	}

	locked.Store(false)
	later.Store(true)

	verifyingPush(t, service, newBuild(1, 4, 1))

	if n := reads.Load(); n != 0 {
		t.Errorf("a later verifying push read narinfo %s or NAR %s again, %d times", key, gone, n)
	}
}

// A verifying push keeps a narinfo whose file names a NAR S3 has. Before it
// marks, S3 loses that NAR too, and a verifying push of the build whose NAR
// the first push found lost uploads the narinfo again and commits. The file
// now names that NAR, so the narinfo keeps it in its refs.
func TestClaim_NarinfoUploadedMeanwhileKeepsItsNar(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	lost := newBuild(1, 1, 1)
	key, served := keptNarinfo(t, service, 0)
	putTestObject(t.Context(), t, service, key, []byte("StorePath: /nix/store/x\nURL: "+served+"\n"), minio.PutObjectOptions{})

	fired := false

	beforeQuery(t, service, "AwaitRecordingPushes", func() {
		if fired {
			return
		}

		fired = true

		ok(t, service.MinioClient.RemoveObject(t.Context(), service.Bucket, served, minio.RemoveObjectOptions{}))

		resp := verifyingPush(t, service, lost)
		if _, pending := resp.PendingObjects[key]; !pending {
			t.Errorf("narinfo %s, whose file names %s, which S3 lost, is not to be uploaded again", key, served)
		}

		putTestObject(t.Context(), t, service, key, []byte("StorePath: /nix/store/x\nURL: "+lost.nars[0]+"\n"), minio.PutObjectOptions{})
		putObject(t, service, lost.nars[0])
		completePush(t, service, resp.ID)
	})

	verifyingPush(t, service, newBuild(1, 3, 1))

	if !fired {
		t.Fatal("the verifying push did not wait for recording pushes")
	}

	if n := countRows(t, service, `SELECT count(*) FROM objects WHERE key = $1 AND $2 = any(refs)`, key, lost.nars[0]); n != 1 {
		t.Errorf("narinfo %s no longer refers to %s, which its file names", key, lost.nars[0])
	}
}

// S3 fails while a verifying push reads one of two narinfo files. The push
// fails, as it does when S3 fails a check, and that narinfo stays live. The
// other one is marked all the same, so the next push need not read it.
func TestClaim_NarinfoReadErrorFailsThePush(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	key, served := keptNarinfo(t, service, 0)
	other, otherServed := keptNarinfo(t, service, 1)
	putTestObject(t.Context(), t, service, key, zstdCompress(t, []byte("StorePath: /nix/store/x\nURL: "+served+"\n")),
		minio.PutObjectOptions{ContentEncoding: "zstd"})
	putTestObject(t.Context(), t, service, other, []byte("StorePath: /nix/store/y\nURL: "+otherServed+"\n"), minio.PutObjectOptions{})

	service.MinioClient = interceptedS3Client(t, func(r *http.Request, next http.RoundTripper) (*http.Response, error) {
		resp, err := next.RoundTrip(r)
		if err == nil && r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/"+key) {
			resp.Body = struct {
				io.Reader
				io.Closer
			}{iotest.ErrReader(errors.New("connection reset")), resp.Body}
		}

		return resp, err //nolint:wrapcheck // test transport
	})

	if rr := sendPush(t.Context(), service, verifyingPushBody(t, newBuild(1, 3, 2))); rr.Code == http.StatusOK {
		t.Errorf("a verifying push succeeded though S3 failed while it read narinfo %s", key)
	}

	if n := countRows(t, service, `SELECT count(*) FROM objects WHERE key = $1 AND deleted_at IS NULL`, key); n != 1 {
		t.Errorf("narinfo %s was tombstoned, though S3 failed while it was read", key)
	}

	if n := countRows(t, service, `SELECT cardinality(refs) FROM objects WHERE key = $1`, other); n != 1 {
		t.Errorf("narinfo %s has %d refs, though the push read its file and found one of its NARs lost", other, n)
	}
}

// S3 fails while a verifying push reads a narinfo file, and the mark fails
// too. The push reports both.
func TestClaim_NarinfoReadAndMarkErrorsAreBothReported(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	key, served := keptNarinfo(t, service, 0)
	putTestObject(t.Context(), t, service, key, []byte("StorePath: /nix/store/x\nURL: "+served+"\n"), minio.PutObjectOptions{})

	_, err := service.Pool.Exec(t.Context(),
		`CREATE FUNCTION refuse_mark() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'mark refused'; END $$`)
	ok(t, err)
	_, err = service.Pool.Exec(t.Context(),
		`CREATE TRIGGER refuse_mark BEFORE UPDATE ON objects FOR EACH ROW EXECUTE FUNCTION refuse_mark()`)
	ok(t, err)

	service.MinioClient = interceptedS3Client(t, func(r *http.Request, next http.RoundTripper) (*http.Response, error) {
		resp, err := next.RoundTrip(r)
		if err == nil && r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/"+key) {
			resp.Body = struct {
				io.Reader
				io.Closer
			}{iotest.ErrReader(errors.New("connection reset")), resp.Body}
		}

		return resp, err //nolint:wrapcheck // test transport
	})

	rr := sendPush(t.Context(), service, verifyingPushBody(t, newBuild(1, 3, 1)))
	for _, want := range []string{"connection reset", "mark refused"} {
		if !strings.Contains(rr.Body.String(), want) {
			t.Errorf("a failed verifying push answered %d %q, which does not say %q", rr.Code, rr.Body.String(), want)
		}
	}
}

// S3 throttles a verifying push that reads a narinfo file. The push is
// answered as throttled, so that the client tries again.
func TestClaim_ThrottledNarinfoReadIsAnsweredAsThrottled(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	key, served := keptNarinfo(t, service, 0)
	putTestObject(t.Context(), t, service, key, []byte("StorePath: /nix/store/x\nURL: "+served+"\n"), minio.PutObjectOptions{})

	service.MinioClient = interceptedS3Client(t, func(r *http.Request, next http.RoundTripper) (*http.Response, error) {
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/"+key) {
			return &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Header:     http.Header{"Content-Type": {"application/xml"}},
				Body:       io.NopCloser(strings.NewReader(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>SlowDown</Code></Error>`)),
				Request:    r,
			}, nil
		}

		return next.RoundTrip(r)
	})

	if rr := sendPush(t.Context(), service, verifyingPushBody(t, newBuild(1, 3, 1))); rr.Code != http.StatusTooManyRequests {
		t.Errorf("a verifying push S3 throttled was answered %d %q", rr.Code, rr.Body.String())
	}
}

// laterReadsWait lets through the first buffer of a body, which a narinfo
// read fills for the zstd frame header before it takes from the budget, and
// holds the read after it until release is closed, calling started first.
type laterReadsWait struct {
	io.ReadCloser

	started func()
	release <-chan struct{}
	sent    int
	held    bool
}

func (r *laterReadsWait) Read(p []byte) (int, error) {
	if !r.held && r.sent >= server.NarinfoLineSize {
		r.held = true
		r.started()
		<-r.release
	}

	n, err := r.ReadCloser.Read(p)
	r.sent += n

	return n, err //nolint:wrapcheck // test body
}

// readsWaitingForBudget counts the goroutines of this process parked until
// the budget of narinfo reads lets them read.
func readsWaitingForBudget() int {
	buf := make([]byte, 1<<20)

	n := runtime.Stack(buf, true)
	for n == len(buf) {
		buf = make([]byte, 2*len(buf))
		n = runtime.Stack(buf, true)
	}

	waiting := 0

	for g := range strings.SplitSeq(string(buf[:n]), "\n\n") {
		header, _, _ := strings.Cut(g, "\n")
		if strings.Contains(header, " [select") && strings.Contains(g, "semaphore.(*Weighted).Acquire") &&
			strings.Contains(g, "parseNarinfo") {
			waiting++
		}
	}

	return waiting
}

// paddedNarinfo is a narinfo naming url, with a line of random hex so that
// its file, compressed, takes S3 more than one read to send.
func paddedNarinfo(t *testing.T, url string) []byte {
	t.Helper()

	padding := make([]byte, 32<<10)
	_, err := rand.Read(padding)
	ok(t, err)

	return []byte("StorePath: /nix/store/x\nURL: " + url + "\nPadding: " + hex.EncodeToString(padding) + "\n")
}

// narinfoReads makes a verifying push read n compressed narinfo files that
// encode makes, holds each read once it took from the budget, and returns
// how many were read at once and how many waited for the budget, once all n
// are one or the other.
func narinfoReads(t *testing.T, n int, encode func(plain []byte) []byte) (int, int) {
	t.Helper()

	service := claimService(t)
	defer service.Close()

	service.S3Concurrency = n
	narinfos := make(map[string]bool, n)

	for out := range n {
		key, served := keptNarinfo(t, service, out)
		putTestObject(t.Context(), t, service, key, encode(paddedNarinfo(t, served)), minio.PutObjectOptions{ContentEncoding: "zstd"})
		narinfos[key] = true
	}

	var (
		mu      sync.Mutex
		reading int
	)

	release := make(chan struct{})
	started := func() {
		mu.Lock()
		defer mu.Unlock()

		reading++
	}

	service.MinioClient = interceptedS3Client(t, func(r *http.Request, next http.RoundTripper) (*http.Response, error) {
		resp, err := next.RoundTrip(r)

		key := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
		if err == nil && r.Method == http.MethodGet && narinfos[key] {
			resp.Body = &laterReadsWait{ReadCloser: resp.Body, started: started, release: release}
		}

		return resp, err //nolint:wrapcheck // test transport
	})

	body := verifyingPushBody(t, newBuild(1, 3, n))
	done := make(chan *httptest.ResponseRecorder, 1)

	go func() { done <- sendPush(t.Context(), service, body) }()

	for {
		mu.Lock()
		r := reading
		mu.Unlock()

		w := readsWaitingForBudget()
		if r == n || (w > 0 && r+w == n) {
			close(release)
			pushAnswer(t, <-done)

			return r, w
		}

		select {
		case rr := <-done:
			close(release)
			pushAnswer(t, rr)
			t.Fatalf("the push ended with %d narinfo files read at once and %d waiting, of %d", r, w, n)
		default:
			runtime.Gosched()
		}
	}
}

// A verifying push reads narinfo files the client writes, whose frames ask
// for a window the size of the file. They do not wait for each other.
func TestClaim_SmallNarinfoReadsDoNotWait(t *testing.T) { //nolint:paralleltest // counts the goroutines of the process
	n := 8

	if reading, waiting := narinfoReads(t, n, func(plain []byte) []byte { return zstdCompress(t, plain) }); waiting != 0 {
		t.Errorf("a verifying push read %d of %d small narinfo files at once, the others waited", reading, n)
	}
}

// A verifying push reads narinfo files whose frames ask for the largest
// window, more than the budget holds the decoders of. Some wait. A decoder
// holds at least the window and three blocks; where it decodes sequences in
// two passes (arm64, for windows of 1 MiB and more) also as many sequences
// as a block header may state, three ints each. The push charges them on
// every platform, so the test counts them too.
func TestClaim_WideWindowNarinfoReadsWait(t *testing.T) { //nolint:paralleltest // counts the goroutines of the process
	n := server.MaxClosureRequestBody/(server.MaxNarinfoSize+3*128<<10+(0x7f00+0xffff)*3*8) + 1

	encode := func(plain []byte) []byte {
		var file bytes.Buffer

		encoder, err := zstd.NewWriter(&file, zstd.WithWindowSize(server.MaxNarinfoSize))
		ok(t, err)
		_, err = encoder.Write(plain)
		ok(t, err)
		// Flushed before Close, the frame states its window, not its size.
		ok(t, encoder.Flush())
		ok(t, encoder.Close())

		var header zstd.Header
		ok(t, header.Decode(file.Bytes()))

		if header.SingleSegment || header.WindowSize != server.MaxNarinfoSize {
			t.Fatalf("the test file asks for a window of %d, not %d", header.WindowSize, server.MaxNarinfoSize)
		}

		return file.Bytes()
	}

	if reading, _ := narinfoReads(t, n, encode); reading == n {
		t.Errorf("a verifying push read all %d narinfo files asking for a %d byte window at once", n, server.MaxNarinfoSize)
	}
}

// A narinfo file decodes to more than the proxy serves. A verifying push
// asks for it again, though it names a NAR S3 has.
func TestClaim_OversizedNarinfoIsStale(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	key, served := keptNarinfo(t, service, 0)

	// Written as a stream, so the frame does not state its size.
	var file bytes.Buffer

	encoder, err := zstd.NewWriter(&file)
	ok(t, err)
	_, err = encoder.Write(append([]byte("URL: "+served+"\n"), bytes.Repeat([]byte("References: x\n"), server.MaxNarinfoSize/14+1)...))
	ok(t, err)
	ok(t, encoder.Close())
	putTestObject(t.Context(), t, service, key, file.Bytes(), minio.PutObjectOptions{ContentEncoding: "zstd"})

	if _, pending := verifyingPush(t, service, newBuild(1, 3, 1)).PendingObjects[key]; !pending {
		t.Errorf("narinfo %s decodes to more than %d bytes and is not to be uploaded again", key, server.MaxNarinfoSize)
	}
}

// The second frame of a narinfo file asks for a wider window than the
// first, whose window a verifying push took from the budget. The push asks
// for the narinfo again, though that frame names a NAR S3 has.
func TestClaim_WiderLaterFrameIsStale(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	key, served := keptNarinfo(t, service, 0)

	var file bytes.Buffer

	_, err := file.Write(zstdCompress(t, []byte("StorePath: /nix/store/x\n")))
	ok(t, err)

	encoder, err := zstd.NewWriter(&file, zstd.WithWindowSize(server.MaxNarinfoSize))
	ok(t, err)
	_, err = encoder.Write([]byte("URL: " + served + "\n"))
	ok(t, err)
	ok(t, encoder.Flush())
	ok(t, encoder.Close())

	putTestObject(t.Context(), t, service, key, file.Bytes(), minio.PutObjectOptions{ContentEncoding: "zstd"})

	if _, pending := verifyingPush(t, service, newBuild(1, 3, 1)).PendingObjects[key]; !pending {
		t.Errorf("narinfo %s has a frame wider than its first and is not to be uploaded again", key)
	}
}

// A narinfo file starts with a skippable frame, whose window narinfoWindow
// does not know. A verifying push asks for it again, though the frame after
// it names a NAR S3 has.
func TestClaim_SkippableFrameIsStale(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	key, served := keptNarinfo(t, service, 0)

	// Magic 0x184D2A50 and 4 bytes of user data (RFC 8878, 3.1.2).
	skippable := []byte{0x50, 0x2a, 0x4d, 0x18, 4, 0, 0, 0, 0, 0, 0, 0}
	file := slices.Concat(skippable, zstdCompress(t, []byte("URL: "+served+"\n")))
	putTestObject(t.Context(), t, service, key, file, minio.PutObjectOptions{ContentEncoding: "zstd"})

	if _, pending := verifyingPush(t, service, newBuild(1, 3, 1)).PendingObjects[key]; !pending {
		t.Errorf("narinfo %s starts with a skippable frame and is not to be uploaded again", key)
	}
}

// S3 gives a narinfo file's size as what the proxy serves, and no ETag, so
// its file may change before it is read; then it sends a longer file. Its
// first frame ends one byte past that size and decodes to less. A verifying
// push asks for the narinfo again, though it names a NAR S3 has.
func TestClaim_NarinfoLongerThanItsSizeIsStale(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	key, served := keptNarinfo(t, service, 0)

	// Magic, a frame with no size or checksum, and a 128 KiB window, then
	// raw blocks (RFC 8878, 3.1.1).
	frame := []byte{0x28, 0xb5, 0x2f, 0xfd, 0, 7 << 3}
	data := append([]byte("URL: "+served+"\n"), bytes.Repeat([]byte("x"), server.MaxNarinfoSize)...)

	for len(frame) < server.MaxNarinfoSize+1 {
		n := min(128<<10, server.MaxNarinfoSize+1-len(frame)-3)

		header := n << 3
		if len(frame)+3+n == server.MaxNarinfoSize+1 {
			header |= 1
		}

		frame = append(frame, byte(header), byte(header>>8), byte(header>>16)) //nolint:gosec // a block header, 3 bytes
		frame = append(frame, data[:n]...)
		data = data[n:]
	}

	putTestObject(t.Context(), t, service, key, slices.Concat(frame, zstdCompress(t, []byte("x"))),
		minio.PutObjectOptions{ContentEncoding: "zstd"})

	service.MinioClient = interceptedS3Client(t, func(r *http.Request, next http.RoundTripper) (*http.Response, error) {
		resp, err := next.RoundTrip(r)
		if err == nil && strings.HasSuffix(r.URL.Path, "/"+key) {
			resp.Header.Del("ETag")

			if r.Method == http.MethodHead {
				resp.Header.Set("Content-Length", strconv.Itoa(server.MaxNarinfoSize))
				resp.ContentLength = server.MaxNarinfoSize
			}
		}

		return resp, err //nolint:wrapcheck // test transport
	})

	if _, pending := verifyingPush(t, service, newBuild(1, 3, 1)).PendingObjects[key]; !pending {
		t.Errorf("narinfo %s is longer than %d bytes as read and is not to be uploaded again", key, server.MaxNarinfoSize)
	}
}

// S3 lost the narinfo file of a committed build, not its NAR. A verifying
// push of another build is told to upload the narinfo, and publishes its own.
func TestClaim_LostNarinfoIsReplaced(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	lost, next := newBuild(1, 1, 1), newBuild(1, 2, 1)
	key := lost.keys()[0]

	lost.commit(t, service)
	putObject(t, service, lost.nars[0])

	resp := verifyingPush(t, service, next)

	if _, pending := resp.PendingObjects[key]; !pending {
		t.Fatalf("narinfo %s is not to be uploaded again: %v", key, resp.PendingObjects)
	}

	if told := next.sign(t, service, resp.ID); told[key] != next.nars[0] {
		t.Errorf("next build was told to publish %s, whose narinfo S3 lost", told[key])
	}
}

// A verifying push finds the lost NAR but never finishes. A later push of
// the lost build that does not verify uploads the NAR again with its
// narinfo.
func TestClaim_LostNarIsUploadedAgain(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	lost, next := newBuild(1, 1, 1), newBuild(1, 2, 1)
	key := lost.keys()[0]

	lost.commit(t, service)
	putObject(t, service, key)
	verifyingPush(t, service, next)

	again := createPush(t, service, lost.keys(), []map[string]any{
		{"key": key, "type": "narinfo", "refs": []string{lost.nars[0]}},
		{"key": lost.nars[0], "type": "nar", "refs": []string{}},
	})

	for _, k := range []string{key, lost.nars[0]} {
		if _, pending := again.PendingObjects[k]; !pending {
			t.Errorf("%s is not to be uploaded again, though S3 lost the NAR: %v", k, again.PendingObjects)
		}
	}
}

// GC marked a build. While a verifying push of it checks S3, another push
// uploads the build again and commits it. The verifying push read the rows
// tombstoned and did not ask S3 for them, so it leaves them.
func TestClaim_RowUploadedAgainMeanwhileIsLeft(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	bld := newBuild(1, 1, 1)
	keys := []string{bld.keys()[0], bld.nars[0]}

	bld.commit(t, service)

	testRequest(t, &TestRequest{
		method:  "DELETE",
		path:    "/api/closures?older-than=0s&failed-uploads-older-than=1h",
		handler: service.CleanupClosuresOlder,
	})

	if status := waitForGC(t, service); status.State != api.GCTaskStateSucceeded {
		t.Fatalf("garbage collection ended as %s", status.State)
	}

	var fired atomic.Bool

	afterQuery(t, service, "GetExistingObjects", func() {
		if fired.Swap(true) {
			return
		}

		id := bld.push(t, service)

		for _, key := range keys {
			putObject(t, service, key)
		}

		completePush(t, service, id)
	})

	verifyingPush(t, service, bld)

	if !fired.Load() {
		t.Fatal("the build was not uploaded again while the verifying push checked S3")
	}

	if n := countRows(t, service, `SELECT count(*) FROM objects WHERE key = any($1) AND deleted_at IS NULL`, keys); n != len(keys) {
		t.Errorf("%d of the %d rows uploaded again meanwhile are live", n, len(keys))
	}
}

// Between a verifying push's read and its tombstone, a verifying push of a
// client that does not claim uploads, registers and commits its own narinfo.
// The row no longer has the refs the first push read, so that push leaves it.
func TestClaim_BuildPublishedMeanwhileStays(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	lost, first, second := newBuild(1, 1, 1), newBuild(1, 2, 1), newBuild(1, 3, 1)
	key := lost.keys()[0]

	lost.commit(t, service)
	putObject(t, service, key)

	var fired atomic.Bool

	afterQuery(t, service, "GetExistingObjects", func() {
		if fired.Swap(true) {
			return
		}

		resp := verifyingPush(t, service, first)
		first.signAs(t, service, resp.ID, false)

		for _, k := range []string{first.nars[0], key} {
			putObject(t, service, k)

			body, err := json.Marshal(map[string]any{"object_key": k, "push_id": resp.ID})
			ok(t, err)
			testRequest(t, &TestRequest{method: "POST", path: "/api/uploads/complete", body: body, handler: service.CompleteUploadHandler})
		}

		completePush(t, service, resp.ID)
	})

	verifyingPush(t, service, second)

	if !fired.Load() {
		t.Fatal("no push ran between the read and the tombstone")
	}

	if n := countRows(t, service, `SELECT count(*) FROM objects WHERE key = $1 AND $2 = any(refs)`, key, first.nars[0]); n != 1 {
		t.Fatalf("narinfo %s does not refer to the NAR registered in between", key)
	}

	if n := countRows(t, service, `SELECT count(*) FROM objects WHERE key = $1 AND deleted_at IS NULL`, key); n != 1 {
		t.Errorf("narinfo %s, published by another push since the push read it, was tombstoned", key)
	}
}

// S3 lost the narinfo file and the NAR of a committed build. A verifying push
// of another build finds both but never finishes. A later push of the lost
// build that does not verify uploads the NAR again with its narinfo.
func TestClaim_LostNarinfoAndNarAreUploadedAgain(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	lost, next := newBuild(1, 1, 1), newBuild(1, 2, 1)
	key := lost.keys()[0]

	lost.commit(t, service)
	verifyingPush(t, service, next)

	again := createPush(t, service, lost.keys(), []map[string]any{
		{"key": key, "type": "narinfo", "refs": []string{lost.nars[0]}},
		{"key": lost.nars[0], "type": "nar", "refs": []string{}},
	})

	for _, k := range []string{key, lost.nars[0]} {
		if _, pending := again.PendingObjects[k]; !pending {
			t.Errorf("%s is not to be uploaded again, though S3 lost it: %v", k, again.PendingObjects)
		}
	}
}

// S3 lost the narinfo file of a build, not its NAR. A verifying push
// tombstones the narinfo; the row of the NAR, which S3 holds, stays live.
func TestClaim_PresentRowStaysLive(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	bld := newBuild(1, 1, 1)
	key := bld.keys()[0]

	bld.commit(t, service)
	putObject(t, service, bld.nars[0])
	verifyingPush(t, service, bld)

	if n := countRows(t, service, `SELECT count(*) FROM objects WHERE key = $1 AND deleted_at IS NOT NULL`, key); n != 1 {
		t.Errorf("the narinfo S3 lost was not tombstoned")
	}

	if n := countRows(t, service, `SELECT count(*) FROM objects WHERE key = $1 AND deleted_at IS NULL`, bld.nars[0]); n != 1 {
		t.Errorf("the row of the NAR S3 holds was tombstoned")
	}
}

// S3 lost nothing: a verifying push neither waits for recording pushes nor
// tombstones.
func TestClaim_NothingLostNothingMarked(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	bld := newBuild(1, 1, 1)
	bld.commit(t, service)
	putObject(t, service, bld.keys()[0])
	putObject(t, service, bld.nars[0])

	beforeQuery(t, service, "AwaitRecordingPushes", func() {
		t.Error("a verifying push that lost nothing waited for recording pushes")
	})

	if resp := verifyingPush(t, service, bld); len(resp.PendingObjects) != 0 {
		t.Errorf("nothing is lost, but the push is to upload %v", resp.PendingObjects)
	}
}

// A push of another build that does not verify is told the narinfo is cached
// and holds a pending row for it. A verifying push then finds the NAR lost.
// It leaves the row: the first push commits it without an upload, and a
// tombstone would come back to life with that push's refs. It tombstones the
// row of the lost NAR, which no push holds. A later verifying push is asked
// for the narinfo again, and leaves the marks of the NAR's row as they are.
func TestClaim_RowHeldByAnotherPushIsLeft(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	lost, other, next, later := newBuild(1, 1, 1), newBuild(1, 2, 1), newBuild(1, 3, 1), newBuild(1, 4, 1)
	key := lost.keys()[0]

	lost.commit(t, service)
	putObject(t, service, key)

	held := createPush(t, service, other.keys(), []map[string]any{
		{"key": key, "type": "narinfo", "refs": []string{other.nars[0]}},
		{"key": other.nars[0], "type": "nar", "refs": []string{}},
	})
	if _, pending := held.PendingObjects[key]; pending {
		t.Fatalf("narinfo %s is to be uploaded by a push that does not verify", key)
	}

	putObject(t, service, other.nars[0])
	verifyingPush(t, service, next)

	if n := countRows(t, service, `SELECT count(*) FROM objects WHERE key = $1 AND deleted_at IS NULL`, key); n != 1 {
		t.Errorf("narinfo %s was tombstoned though another push holds a pending row for it", key)
	}

	const mark = `SELECT coalesce(first_deleted_at::text, '') FROM objects WHERE key = $1`

	var marked, after string

	ok(t, service.Pool.QueryRow(t.Context(), mark, lost.nars[0]).Scan(&marked))

	if marked == "" {
		t.Errorf("the row of NAR %s, which S3 lost and no push holds, was not tombstoned", lost.nars[0])
	}

	completePush(t, service, held.ID)

	if _, pending := verifyingPush(t, service, later).PendingObjects[key]; !pending {
		t.Errorf("a later verifying push is not asked for narinfo %s, whose NAR S3 lost", key)
	}

	ok(t, service.Pool.QueryRow(t.Context(), mark, lost.nars[0]).Scan(&after))

	if after != marked {
		t.Errorf("the marks of NAR %s were set anew: first_deleted_at was %q and is %q", lost.nars[0], marked, after)
	}
}

// A push that does not verify publishes a live narinfo as a root, or a build
// that depends on it. It holds no pending row for the narinfo, only the root
// or a reference to it. A verifying push then finds the narinfo's NAR lost.
// It leaves the row, as the mark would, and the first push commits.
func TestClaim_RowAnotherPushRefersToIsLeft(t *testing.T) {
	t.Parallel()

	lost, dependent := newBuild(1, 1, 1), newBuild(2, 1, 1)
	key := lost.keys()[0]
	own := []map[string]any{
		{"key": key, "type": "narinfo", "refs": []string{lost.nars[0]}},
		{"key": lost.nars[0], "type": "nar", "refs": []string{}},
	}

	for name, push := range map[string]struct {
		roots   []string
		objects []map[string]any
	}{
		"root": {lost.keys(), own},
		"ref": {dependent.keys(), append([]map[string]any{
			{"key": dependent.keys()[0], "type": "narinfo", "refs": []string{dependent.nars[0], key}},
			{"key": dependent.nars[0], "type": "nar", "refs": []string{}},
		}, own...)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			service := claimService(t)
			defer service.Close()

			lost.commit(t, service)
			putObject(t, service, key)

			held := createPush(t, service, push.roots, push.objects)
			if _, pending := held.PendingObjects[key]; pending {
				t.Fatalf("narinfo %s is to be uploaded by a push that does not verify", key)
			}

			verifyingPush(t, service, newBuild(1, 2, 1))

			if n := countRows(t, service, `SELECT count(*) FROM objects WHERE key = $1 AND deleted_at IS NULL`, key); n != 1 {
				t.Errorf("narinfo %s was tombstoned though another push needs it", key)
			}

			completePush(t, service, held.ID)
		})
	}
}

// advisoryLockWaiters counts the backends of the test's database that wait
// for an advisory lock, as the recording lock is.
const advisoryLockWaiters = `SELECT count(*) FROM pg_locks AS l
	INNER JOIN pg_database AS d ON d.oid = l.database
	WHERE d.datname = current_database() AND l.locktype = 'advisory' AND NOT l.granted`

// A push is recording its pending rows while a verifying push is about to
// tombstone a row it records. The verifying push waits until the rows are
// committed, sees them, and leaves the row.
func TestClaim_PushRecordingMeanwhileIsSeen(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	lost, other, next := newBuild(1, 1, 1), newBuild(1, 2, 1), newBuild(1, 3, 1)
	key := lost.keys()[0]

	lost.commit(t, service)
	putObject(t, service, key)

	var (
		fired  atomic.Bool
		answer *httptest.ResponseRecorder
	)

	verified := make(chan struct{})
	body := verifyingPushBody(t, next)

	afterQuery(t, service, "RecordPendingObjects", func() {
		if fired.Swap(true) {
			return
		}

		go func() {
			defer close(verified)

			answer = sendPush(t.Context(), service, body)
		}()

		// Until the verifying push waits for this push, or returns without waiting.
		for countRows(t, service, advisoryLockWaiters) == 0 {
			select {
			case <-verified:
				return
			default:
				time.Sleep(10 * time.Millisecond)
			}
		}
	})

	createPush(t, service, other.keys(), []map[string]any{
		{"key": key, "type": "narinfo", "refs": []string{other.nars[0]}},
		{"key": other.nars[0], "type": "nar", "refs": []string{}},
	})

	<-verified
	pushAnswer(t, answer)

	if n := countRows(t, service, `SELECT count(*) FROM objects WHERE key = $1 AND deleted_at IS NULL`, key); n != 1 {
		t.Errorf("narinfo %s was tombstoned though a push recorded a pending row for it meanwhile", key)
	}
}

// A push starts to record its rows while a verifying push is about to send
// the tombstoning statement. It waits until the tombstone is committed,
// reads it, and is asked to upload the narinfo.
func TestClaim_PushRecordingLaterWaits(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	lost, other, next := newBuild(1, 1, 1), newBuild(1, 2, 1), newBuild(1, 3, 1)
	key := lost.keys()[0]

	lost.commit(t, service)
	putObject(t, service, key)

	var (
		fired  atomic.Bool
		waited atomic.Bool
		answer *httptest.ResponseRecorder
	)

	recorded := make(chan struct{})

	body, err := json.Marshal(map[string]any{"roots": other.keys(), "objects": []map[string]any{
		{"key": key, "type": "narinfo", "refs": []string{other.nars[0]}},
		{"key": other.nars[0], "type": "nar", "refs": []string{}},
	}})
	ok(t, err)

	beforeQuery(t, service, "MarkLostObjects", func() {
		if fired.Swap(true) {
			return
		}

		go func() {
			defer close(recorded)

			answer = sendPush(t.Context(), service, body)
		}()

		// Until the later push waits for the lock, or has returned.
		for countRows(t, service, advisoryLockWaiters) == 0 {
			select {
			case <-recorded:
				return
			default:
				time.Sleep(10 * time.Millisecond)
			}
		}

		waited.Store(true)
	})

	verifyingPush(t, service, next)

	if !fired.Load() {
		t.Fatal("the verifying push sent no tombstoning statement")
	}

	<-recorded

	later := pushAnswer(t, answer)

	if !waited.Load() {
		t.Errorf("a push recorded its rows between the lock and the tombstoning statement: it did not wait")
	}

	if _, pending := later.PendingObjects[key]; !pending {
		t.Errorf("the push that recorded later is not asked for narinfo %s: %v", key, later.PendingObjects)
	}
}

// A mark took its snapshot before a verifying push recorded, and reaches the
// rows after that push tombstoned them. Its own time is older, so it leaves
// the times the push wrote. The rows then count as marked once, and later
// marks and the sweep take them.
func TestClaim_MarkAfterTombstoneIsOneMark(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	ctx := t.Context()

	lost, next := newBuild(1, 1, 1), newBuild(1, 2, 1)
	key, nar := lost.keys()[0], lost.nars[0]
	first := strings.Repeat("0", 32) + ".narinfo" // sorts before key and nar

	// Live rows that no closure reaches. The narinfo file is in S3, the NAR is not.
	_, err := service.Pool.Exec(ctx,
		`INSERT INTO objects (key, refs) VALUES ($1, '{}'), ($2, $3), ($4, '{}')`, first, key, []string{nar}, nar)
	ok(t, err)
	putObject(t, service, key)

	holder, err := service.Pool.Begin(ctx)
	ok(t, err)

	defer func() { _ = holder.Rollback(ctx) }()

	_, err = holder.Exec(ctx, `SELECT 1 FROM objects WHERE key = $1 FOR UPDATE`, first)
	ok(t, err)

	marked := make(chan error, 1)

	go func() {
		_, markErr := pg.New(service.Pool).MarkStaleObjects(ctx)
		marked <- markErr
	}()

	// The mark has its snapshot and waits for the first row in key order.
	waitForLockWaiter(t, service)
	verifyingPush(t, service, next)

	if n := countRows(t, service,
		`SELECT count(*) FROM objects WHERE key = any($1) AND deleted_at = first_deleted_at`, []string{key, nar}); n != 2 {
		t.Fatalf("the verifying push tombstoned %d of the 2 rows", n)
	}

	ok(t, holder.Rollback(ctx))
	ok(t, <-marked)

	if n := countRows(t, service, `SELECT count(*) FROM objects WHERE deleted_at < first_deleted_at`); n != 0 {
		t.Errorf("%d rows have deleted_at before first_deleted_at: no mark matches them and no sweep takes them", n)
	}

	collectGarbage(t, service)
	collectGarbage(t, service)

	if n := countRows(t, service, `SELECT count(*) FROM objects WHERE key = any($1)`, []string{first, key, nar}); n != 0 {
		t.Errorf("%d of the 3 unreachable tombstones are left after two forced collections", n)
	}
}

// A limit: the lost build itself is published again, with the same refs,
// while a verifying push of another build is about to tombstone what it
// found lost. The refs do not tell the rows apart, so the push tombstones
// them, wins the narinfo, and deletes the narinfo file published meanwhile
// before it uploads its own. Until it does, the cache misses the narinfo,
// but no narinfo refers to a NAR S3 lost.
func TestClaim_SameBuildPublishedAgainIsTaken(t *testing.T) {
	t.Parallel()

	service := claimService(t)
	defer service.Close()

	lost, other := newBuild(1, 1, 1), newBuild(1, 3, 1)
	key := lost.keys()[0]

	lost.commit(t, service)
	putObject(t, service, key)

	var fired atomic.Bool

	beforeQuery(t, service, "AwaitRecordingPushes", func() {
		if fired.Swap(true) {
			return
		}

		resp := verifyingPush(t, service, lost)
		if told := lost.sign(t, service, resp.ID); told[key] != lost.nars[0] {
			t.Errorf("lost build was told to publish %s", told[key])
		}

		putObject(t, service, lost.nars[0])
		putObject(t, service, key)
		completePush(t, service, resp.ID)
	})

	resp := verifyingPush(t, service, other)
	if !fired.Load() {
		t.Fatal("the lost build was not published again while the other push checked S3")
	}

	if told := other.sign(t, service, resp.ID); told[key] != other.nars[0] {
		t.Fatalf("other build was told to publish %s", told[key])
	}

	if _, err := service.MinioClient.StatObject(t.Context(), service.Bucket, key, minio.StatObjectOptions{}); minio.ToErrorResponse(err).Code != minio.NoSuchKey {
		t.Errorf("narinfo published again was not deleted for the other build: %v", err)
	}

	completePush(t, service, resp.ID)

	if n := countRows(t, service, `SELECT count(*) FROM objects WHERE key = $1 AND refs = $2 AND deleted_at IS NULL`, key, other.nars); n != 1 {
		t.Errorf("narinfo %s does not refer to the other build's NAR alone", key)
	}
}
