package client

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
)

const (
	DefaultStreamBatchSize = 50
	// DefaultStreamParallel is the number of concurrent pushes. Each push
	// has its own NAR upload pool; a few in parallel keep closure setup of
	// the next batch off the critical path.
	DefaultStreamParallel = 4
	// Single-path retries of a failed batch before the server is blamed.
	streamIsolationProbes = 3

	streamStatusOK    = "ok"
	streamStatusError = "error"

	streamSkippedMaxNarSize = "max-nar-size"
)

type StreamPushFunc func(ctx context.Context, paths []string) (map[string]PathReport, error)

// StreamRequest is the JSON form of an input line. A build-farm worker sends
// one per finished build so its outputs commit together.
type StreamRequest struct {
	ID    uint64   `json:"id,omitempty"` // echoed in each result so concurrent requests may share paths
	Paths []string `json:"paths,omitempty"`
	// Derivation of a failed build, in place of Paths. Its kept log is
	// pushed and the one result names the derivation.
	Log string `json:"log,omitempty"`
}

// A farm worker's QueryValidPaths request names a whole closure on one line.
const maxRequestLine = 64 << 20

type StreamResult struct {
	ID      uint64 `json:"id,omitempty"`
	Path    string `json:"path"`
	Status  string `json:"status"`
	Message string `json:"message,omitempty"`
	// Why an "ok" path is not in the cache after all. Message has the details.
	Skipped string `json:"skipped,omitempty"`
	// What the server signed the path with, so the caller can add them to its own store.
	Signatures []string `json:"signatures,omitempty"`
	// NAR hash the cache serves for the path, when another build of it was
	// published first. The pushed build is not in the cache.
	OtherBuild string `json:"other_build,omitempty"`
}

// StreamPusher pushes store paths read line by line from a reader as they
// arrive and writes one JSON StreamResult per input path, so a long-running
// CI driver learns per path when it is cached. While all `parallel` pushes
// are busy, incoming paths accumulate into one batch of up to `batchSize`.
// A line starting with `{` is a StreamRequest and forms a batch of its own.
type StreamPusher struct {
	// Pushes the log of a derivation. Without it a log request is refused.
	PushLog func(ctx context.Context, drvPath string) error

	push      StreamPushFunc
	parallel  int
	batchSize int
}

func NewStreamPusher(push StreamPushFunc, parallel, batchSize int) *StreamPusher {
	if parallel < 1 {
		parallel = 1
	}

	if batchSize < 1 {
		batchSize = DefaultStreamBatchSize
	}

	return &StreamPusher{push: push, parallel: parallel, batchSize: batchSize}
}

type streamJob struct {
	id     uint64
	paths  []string
	whole  bool   // a request line: all or nothing
	log    bool   // paths holds one derivation whose log is wanted
	reject string // why the line cannot be pushed
}

func parseStreamRequest(line string) streamJob {
	var req StreamRequest
	if err := json.Unmarshal([]byte(line), &req); err != nil || (len(req.Paths) == 0) == (req.Log == "") {
		return streamJob{paths: []string{line}, reject: "bad request line"}
	}

	if req.Log != "" {
		return streamJob{id: req.ID, paths: []string{req.Log}, log: true}
	}

	return streamJob{id: req.ID, paths: req.Paths, whole: true}
}

// A failed request repeats its message for every path, and a reader that
// falls behind stalls all pushes.
const maxResultMessage = 4096

func truncateMessage(msg string) string {
	if len(msg) <= maxResultMessage {
		return msg
	}

	return strings.ToValidUTF8(msg[:maxResultMessage], "") + " [truncated]"
}

func (j streamJob) failed(msg string) []StreamResult {
	results := make([]StreamResult, 0, len(j.paths))
	for _, p := range j.paths {
		results = append(results, StreamResult{ID: j.id, Path: p, Status: streamStatusError, Message: msg})
	}

	return results
}

// Run returns after EOF on `in`, or once ctx is canceled, when every line it
// has taken was answered on `out`. Once canceled it starts no push.
func (s *StreamPusher) Run(ctx context.Context, in io.Reader, out io.Writer) error {
	lines := make(chan string, s.batchSize*s.parallel)
	readErr := make(chan error, 1)

	go func() {
		defer close(lines)

		sc := bufio.NewScanner(in)
		sc.Buffer(nil, maxRequestLine)

		for sc.Scan() {
			p := strings.TrimSpace(sc.Text())
			if p == "" {
				continue
			}

			select {
			case lines <- p:
			case <-ctx.Done():
				return
			}
		}

		readErr <- sc.Err()
	}()

	var (
		outMu sync.Mutex
		wg    sync.WaitGroup
	)

	enc := json.NewEncoder(out)
	jobs := make(chan streamJob)

	for range s.parallel {
		wg.Go(func() {
			for j := range jobs {
				results := s.answer(ctx, j)

				outMu.Lock()

				for _, r := range results {
					r.Message = truncateMessage(r.Message)

					if err := enc.Encode(r); err != nil {
						slog.Error("Failed to write result", "error", err)
					}
				}

				outMu.Unlock()
			}
		})
	}

	s.feed(ctx, lines, jobs)
	close(jobs)
	wg.Wait()

	// The reader may be stuck in a read that nobody ends.
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("reading paths: %w", err)
	}

	if err := <-readErr; err != nil {
		return fmt.Errorf("reading paths: %w", err)
	}

	return nil
}

// Paths gather into one batch until a push is idle to receive it.
func (s *StreamPusher) feed(ctx context.Context, lines <-chan string, jobs chan<- streamJob) {
	var batch []string

	flush := func() {
		if len(batch) > 0 {
			jobs <- streamJob{paths: batch}
			batch = nil
		}
	}
	defer flush()

	take := func(line string) {
		if strings.HasPrefix(line, "{") {
			flush()
			jobs <- parseStreamRequest(line)

			return
		}

		batch = append(batch, line)
		if len(batch) == s.batchSize {
			flush()
		}
	}

	for {
		// Input that is already waiting joins the batch first.
		select {
		case line, ok := <-lines:
			if !ok {
				return
			}

			take(line)

			continue
		default:
		}

		var idle chan<- streamJob
		if len(batch) > 0 {
			idle = jobs
		}

		select {
		case line, ok := <-lines:
			if !ok {
				return
			}

			take(line)
		case idle <- streamJob{paths: batch}:
			batch = nil
		case <-ctx.Done():
			return
		}
	}
}

func (s *StreamPusher) answer(ctx context.Context, j streamJob) []StreamResult {
	switch {
	case j.reject != "":
		return j.failed(j.reject)
	case ctx.Err() != nil:
		return j.failed(ctx.Err().Error())
	case j.log:
		return s.uploadLog(ctx, j)
	case j.whole:
		return s.uploadRequest(ctx, j)
	default:
		return s.upload(ctx, j.paths)
	}
}

func okResult(id uint64, path string, report PathReport) StreamResult {
	res := StreamResult{ID: id, Path: path, Status: streamStatusOK, Signatures: report.Signatures, OtherBuild: report.OtherBuild}
	if report.Skipped != "" {
		res.Skipped, res.Message = streamSkippedMaxNarSize, report.Skipped
	}

	return res
}

func (s *StreamPusher) uploadLog(ctx context.Context, j streamJob) []StreamResult {
	if s.PushLog == nil {
		return j.failed("build logs cannot be pushed here")
	}

	if err := s.PushLog(ctx, j.paths[0]); err != nil {
		slog.Error("Build log upload failed", "error", err, "drv", j.paths[0])

		return j.failed(err.Error())
	}

	return []StreamResult{{ID: j.id, Path: j.paths[0], Status: streamStatusOK}}
}

// All or nothing: the outputs of one build must not be published partially.
func (s *StreamPusher) uploadRequest(ctx context.Context, j streamJob) []StreamResult {
	reports, err := s.push(ctx, j.paths)
	if err != nil {
		slog.Error("Upload failed", "error", err, "count", len(j.paths))

		return j.failed(err.Error())
	}

	results := make([]StreamResult, 0, len(j.paths))
	for _, p := range j.paths {
		results = append(results, okResult(j.id, p, reports[p]))
	}

	return results
}

// A failed batch is retried path by path so one bad path only costs itself.
func (s *StreamPusher) upload(ctx context.Context, batch []string) []StreamResult {
	results := make([]StreamResult, 0, len(batch))

	reports, err := s.push(ctx, batch)
	if err == nil {
		for _, p := range batch {
			results = append(results, okResult(0, p, reports[p]))
		}

		return results
	}

	slog.Error("Upload failed", "error", err, "count", len(batch))

	fail := func(paths []string, err error) {
		for _, p := range paths {
			results = append(results, StreamResult{ID: 0, Path: p, Status: streamStatusError, Message: err.Error()})
		}
	}

	if len(batch) == 1 || ctx.Err() != nil {
		fail(batch, err)

		return results
	}

	succeeded, failures := 0, 0

	for i, p := range batch {
		if succeeded == 0 && failures >= streamIsolationProbes {
			slog.Error("Server seems unavailable, giving up on batch", "untried", len(batch)-i)
			fail(batch[i:], err)

			break
		}

		reports, perr := s.push(ctx, []string{p})
		if perr != nil {
			fail([]string{p}, perr)

			failures++

			continue
		}

		results = append(results, okResult(0, p, reports[p]))
		succeeded++
	}

	return results
}
