package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"

	"golang.org/x/sync/errgroup"
)

const (
	multipartPartSize = 10 * 1024 * 1024       // default/minimum part size
	maxPartSize       = 5 * 1024 * 1024 * 1024 // S3 max part size
	// S3 allows at most 10000 parts. Aim for 9000: zstd can emit a bit more
	// than the input on incompressible data, and rounding to a 16 MiB step
	// gives no slack right at a boundary. The headroom only costs a
	// slightly bigger part size.
	targetMaxParts = 9000
)

// partSizeForNAR returns a part size that keeps the compressed upload under
// S3's 10000-part limit. We don't know the compressed size up front, but the
// uncompressed NAR size is a safe upper bound. Rounded up to 16 MiB steps
// (same as minio-go), clamped to the default 10 MiB and S3's 5 GiB max.
func partSizeForNAR(narSize uint64) int {
	const step = 16 << 20

	size := (narSize + targetMaxParts - 1) / targetMaxParts
	if size <= multipartPartSize {
		return multipartPartSize
	}

	size = (size + step - 1) / step * step
	if size > maxPartSize {
		return maxPartSize
	}

	return int(size)
}

// formatBytes formats bytes in human-readable form (KB/MB/GB).
func formatBytes(bytes uint64) string {
	const unit = 1024
	if bytes < unit {
		return fmt.Sprintf("%dB", bytes)
	}

	div, exp := uint64(unit), 0
	for n := bytes / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}

	return fmt.Sprintf("%.1f%cB", float64(bytes)/float64(div), "KMGTPE"[exp])
}

// MultipartUploadInfo contains multipart upload information.
type MultipartUploadInfo struct {
	UploadID string   `json:"upload_id"`
	PartURLs []string `json:"part_urls"`
}

// CompletedPart represents a completed multipart part.
type CompletedPart struct {
	PartNumber int    `json:"part_number"`
	ETag       string `json:"etag"`
}

// completeMultipartRequest is the request to complete a multipart upload.
type completeMultipartRequest struct {
	ObjectKey string          `json:"object_key"`
	UploadID  string          `json:"upload_id"`
	Parts     []CompletedPart `json:"parts"`
}

// requestMorePartsRequest is the request to request additional part URLs.
type requestMorePartsRequest struct {
	ObjectKey       string `json:"object_key"`
	UploadID        string `json:"upload_id"`
	StartPartNumber int    `json:"start_part_number"`
	NumParts        int    `json:"num_parts"`
}

// requestMorePartsResponse is the response with additional part URLs.
type requestMorePartsResponse struct {
	PartURLs        []string `json:"part_urls"`
	StartPartNumber int      `json:"start_part_number"`
}

// RequestMoreParts requests additional part URLs for an existing multipart upload.
func (c *Client) RequestMoreParts(ctx context.Context, objectKey, uploadID string, startPartNumber, numParts int) ([]string, error) {
	reqURL := c.baseURL.JoinPath("api/multipart/request-parts")

	reqBody := requestMorePartsRequest{
		ObjectKey:       objectKey,
		UploadID:        uploadID,
		StartPartNumber: startPartNumber,
		NumParts:        numParts,
	}

	var respBody requestMorePartsResponse
	if err := c.doJSONRequest(ctx, http.MethodPost, reqURL.String(), reqBody, &respBody, http.StatusOK); err != nil {
		return nil, err
	}

	// Validate that the server returned the correct start part number
	if respBody.StartPartNumber != startPartNumber {
		return nil, fmt.Errorf("server returned start part %d but requested %d", respBody.StartPartNumber, startPartNumber)
	}

	// Validate that the server returned at least one part URL
	if len(respBody.PartURLs) == 0 {
		return nil, fmt.Errorf("server returned empty part URLs list (requested %d parts starting at %d)", numParts, startPartNumber)
	}

	// Validate that none of the URLs are empty strings
	for i, url := range respBody.PartURLs {
		if url == "" {
			return nil, fmt.Errorf("server returned empty URL at index %d (out of %d URLs)", i, len(respBody.PartURLs))
		}
	}

	return respBody.PartURLs, nil
}

// CompleteMultipartUpload completes a multipart upload.
func (c *Client) CompleteMultipartUpload(ctx context.Context, objectKey, uploadID string, parts []CompletedPart) error {
	reqURL := c.baseURL.JoinPath("api/multipart/complete")

	reqBody := completeMultipartRequest{
		ObjectKey: objectKey,
		UploadID:  uploadID,
		Parts:     parts,
	}

	return c.doJSONRequest(ctx, http.MethodPost, reqURL.String(), reqBody, nil, http.StatusOK, http.StatusNoContent)
}

// partsInFlight bounds concurrent part PUTs (and part spool files) per NAR.
const partsInFlight = 4

var errProducerFailed = errors.New("producer failed")

// uploadMultipart uploads what produce writes and completes the upload only
// if produce returned nil: the server registers a completed object.
func (c *Client) uploadMultipart(ctx context.Context, produce func(io.Writer) error, multipartInfo *MultipartUploadInfo, objectKey string, partSize int) error {
	slog.Debug("Uploading", "object_key", objectKey, "part_size", partSize)

	pr, pw := io.Pipe()
	produced := make(chan error, 1)

	go func() {
		err := produce(pw)
		produced <- err

		if err != nil {
			err = errProducerFailed
		}

		_ = pw.CloseWithError(err)
	}()

	parts, err := c.uploadParts(ctx, pr, multipartInfo, objectKey, partSize)

	// Ends a producer that still writes.
	_ = pr.Close()

	if perr := <-produced; perr != nil && (err == nil || errors.Is(err, errProducerFailed)) {
		return perr
	}

	if err != nil {
		return err
	}

	if err := c.CompleteMultipartUpload(ctx, objectKey, multipartInfo.UploadID, parts); err != nil {
		return fmt.Errorf("completing multipart upload: %w", err)
	}

	slog.Debug("Completed upload", "parts", len(parts))

	return nil
}

// uploadParts uploads a stream in parts using presigned URLs, up to
// partsInFlight parts at once.
func (c *Client) uploadParts(ctx context.Context, r io.Reader, multipartInfo *MultipartUploadInfo, objectKey string, partSize int) ([]CompletedPart, error) {
	var (
		mu             sync.Mutex
		completedParts []CompletedPart
	)

	g, gctx := errgroup.WithContext(ctx)
	// Taken before reading a part so spool files are bounded too, not just PUTs.
	slots := make(chan struct{}, partsInFlight)
	partURLs := multipartInfo.PartURLs

	readErr := func() error {
		for partNumber := 1; ; partNumber++ {
			if partNumber > len(partURLs) {
				const additionalParts = 100

				newPartURLs, err := c.RequestMoreParts(gctx, objectKey, multipartInfo.UploadID, partNumber, additionalParts)
				if err != nil {
					return fmt.Errorf("requesting more parts at part %d: %w", partNumber, err)
				}

				partURLs = append(partURLs, newPartURLs...)
				slog.Info("Received additional part URLs", "count", len(newPartURLs), "total_parts", len(partURLs))
			}

			select {
			case slots <- struct{}{}:
			case <-gctx.Done():
				return nil
			}

			file, err := spoolFile()
			if err != nil {
				<-slots

				return fmt.Errorf("staging part %d: %w", partNumber, err)
			}

			n, err := spoolPart(file, r, int64(partSize))
			if n == 0 {
				_ = file.Close()
				<-slots

				if errors.Is(err, io.EOF) {
					return nil
				}

				return fmt.Errorf("reading part %d: %w", partNumber, err)
			}

			last := errors.Is(err, io.EOF)
			if err != nil && !last {
				_ = file.Close()
				<-slots

				return fmt.Errorf("reading part %d: %w", partNumber, err)
			}

			partURL := partURLs[partNumber-1]

			g.Go(func() error {
				defer func() { <-slots }()
				defer func() { _ = file.Close() }()

				etag, err := c.uploadPart(gctx, partURL, file, n)
				if err != nil {
					return fmt.Errorf("uploading part %d: %w", partNumber, err)
				}

				mu.Lock()
				defer mu.Unlock()

				completedParts = append(completedParts, CompletedPart{PartNumber: partNumber, ETag: etag})

				return nil
			})

			if last {
				return nil
			}
		}
	}()

	if err := g.Wait(); err != nil {
		return nil, err //nolint:wrapcheck // wrapped with its part number above
	}

	if readErr != nil {
		return nil, readErr
	}

	slices.SortFunc(completedParts, func(a, b CompletedPart) int { return a.PartNumber - b.PartNumber })

	return completedParts, nil
}

// spoolPart copies up to size bytes of r into file, with io.CopyN's results,
// through a pooled buffer: (*os.File).ReadFrom would allocate one per part.
func spoolPart(file *os.File, r io.Reader, size int64) (int64, error) {
	bufPtr, ok := copyBufferPool.Get().(*[]byte)
	if !ok {
		return 0, errors.New("invalid buffer type from pool")
	}
	defer copyBufferPool.Put(bufPtr)

	n, err := io.CopyBuffer(struct{ io.Writer }{file}, io.LimitReader(r, size), *bufPtr)
	if err == nil && n < size {
		err = io.EOF
	}

	return n, err
}

// uploadPart uploads the first size bytes of file as a single part and
// returns the ETag.
func (c *Client) uploadPart(ctx context.Context, partURL string, file *os.File, size int64) (string, error) {
	resp, err := c.putFile(ctx, partURL, file, size, nil)
	if err != nil {
		return "", err
	}

	defer deferCloseBody(resp)

	if err := checkResponse(resp, http.StatusOK, http.StatusCreated, http.StatusNoContent); err != nil {
		return "", err
	}

	// Get ETag from response
	etag := resp.Header.Get("ETag")
	if etag == "" {
		return "", errors.New("no ETag in response")
	}

	// Remove quotes from ETag if present
	etag = strings.Trim(etag, "\"")

	return etag, nil
}
