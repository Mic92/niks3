package client_test

import (
	"fmt"
	"io"
	"net/http"
	"runtime"
	"slices"
	"sync"
	"testing"

	"github.com/Mic92/niks3/client"
)

// zeros is an endless stream that holds no data of its own.
type zeros struct{}

func (zeros) Read(p []byte) (int, error) {
	clear(p)

	return len(p), nil
}

// writerOnly hides a writer's ReadFrom, so io.Copy uses its own buffer.
type writerOnly struct{ io.Writer }

// inProcessS3 answers every request without net/http's transport, whose own
// per-request copy buffer would otherwise be counted. It records part sizes.
type inProcessS3 struct {
	mu    sync.Mutex
	parts []int64
}

func (s *inProcessS3) RoundTrip(r *http.Request) (*http.Response, error) {
	var n int64
	if r.Body != nil {
		n, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
	}

	if r.Method == http.MethodPut {
		s.mu.Lock()
		s.parts = append(s.parts, n)
		s.mu.Unlock()
	}

	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Etag": {`"etag"`}}, Body: http.NoBody, Request: r}, nil
}

func newInProcessClient(t *testing.T, s3 *inProcessS3, parts int) (*client.Client, *client.MultipartUploadInfo) {
	t.Helper()

	c, err := client.NewTestClientForServer("http://niks3.invalid")
	if err != nil {
		t.Fatal(err)
	}

	c.HTTPClient().Transport = s3

	urls := make([]string, parts)
	for i := range urls {
		urls[i] = fmt.Sprintf("http://s3.invalid/%d", i+1)
	}

	return c, &client.MultipartUploadInfo{UploadID: "upload", PartURLs: urls}
}

// Each added part allocates less than one plain copy of a part: parts are
// staged outside the heap, through a pooled buffer. The bound is measured,
// not chosen. Parts are small so that pool misses (a GC empties the pool;
// a goroutine on another P misses its private slot) add a constant that
// many parts share. UploadMultipart has no zstd encoder, whose pool miss
// would cost 16 MiB.
func TestUploadMultipart_AllocationPerPart(t *testing.T) { //nolint:paralleltest // other tests' allocations would be counted
	const (
		partSize    = 64 << 10
		small, many = 64, 1024
	)

	// One spare URL: the end of the stream is seen on the part after the last.
	c, info := newInProcessClient(t, &inProcessS3{}, many+1)

	var before, after runtime.MemStats

	runtime.ReadMemStats(&before)
	_, _ = io.Copy(writerOnly{io.Discard}, io.LimitReader(zeros{}, partSize))
	runtime.ReadMemStats(&after)
	oneCopy := after.TotalAlloc - before.TotalAlloc

	allocated := func(parts int64) uint64 {
		data := io.LimitReader(zeros{}, parts*partSize)

		runtime.ReadMemStats(&before)
		err := c.UploadMultipart(t.Context(), data, info, "nar/abc.nar.zst", partSize)
		runtime.ReadMemStats(&after)

		if err != nil {
			t.Fatalf("upload of %d parts: %v", parts, err)
		}

		return after.TotalAlloc - before.TotalAlloc
	}

	allocated(small)

	low, high := allocated(small), allocated(many)
	t.Logf("one copy %d; %d parts allocated %d, %d parts allocated %d", oneCopy, small, low, many, high)

	if perPart := (max(high, low) - low) / (many - small); perPart >= oneCopy {
		t.Fatalf("each added part allocated %d, at least one copy of a part (%d)", perPart, oneCopy)
	}
}

// A stream of exactly k parts uploads as k parts, with no empty part after.
func TestUploadMultipart_ExactMultipleSendsNoEmptyPart(t *testing.T) {
	t.Parallel()

	for k := 1; k <= 3; k++ {
		s3 := &inProcessS3{}
		c, info := newInProcessClient(t, s3, k+1)

		if err := c.UploadMultipart(t.Context(), io.LimitReader(zeros{}, int64(4*k)), info, "nar/abc.nar.zst", 4); err != nil {
			t.Fatal(err)
		}

		if want := slices.Repeat([]int64{4}, k); !slices.Equal(s3.parts, want) {
			t.Fatalf("parts %v, want %v", s3.parts, want)
		}
	}
}
