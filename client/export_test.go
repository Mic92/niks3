package client

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/url"
	"time"

	"github.com/Mic92/niks3/ratelimit"
)

// ParsePathInfoJSON exports parsePathInfoJSON for testing.
var ParsePathInfoJSON = parsePathInfoJSON //nolint:gochecknoglobals // test-only re-export

// ShellSplit re-exports shellSplit for the external test package.
var ShellSplit = shellSplit //nolint:gochecknoglobals // test-only re-export

// PartSizeForNAR re-exports partSizeForNAR for the external test package.
var PartSizeForNAR = partSizeForNAR //nolint:gochecknoglobals // test-only re-export

// FilterOversizedClosures re-exports filterOversizedClosures for the external test package.
var FilterOversizedClosures = filterOversizedClosures //nolint:gochecknoglobals // test-only re-export

// FilterOversizedClosuresExcluding re-exports filterOversizedClosuresExcluding for tests.
var FilterOversizedClosuresExcluding = filterOversizedClosuresExcluding //nolint:gochecknoglobals // test-only re-export

// FindUpstreamCachedPaths re-exports findUpstreamCachedPaths for the external test package.
var FindUpstreamCachedPaths = findUpstreamCachedPaths //nolint:gochecknoglobals // test-only re-export

// PrepareClosuresExcluding re-exports prepareClosures for the external test package.
var PrepareClosuresExcluding = prepareClosures //nolint:gochecknoglobals // test-only re-export

// MultipartPartSize re-exports the default part size for tests.
const MultipartPartSize = multipartPartSize

// ScriptTokenWithClock builds a ScriptToken with an injected clock for tests.
var ScriptTokenWithClock = scriptToken //nolint:gochecknoglobals // test-only re-export

// SetUseCaseHack forces macOS case-hack handling for tests and returns the old value.
func SetUseCaseHack(on bool) bool {
	old := useCaseHack
	useCaseHack = on

	return old
}

// HTTPClient exposes the underlying http.Client for testing.
func (c *Client) HTTPClient() *http.Client {
	return c.httpClient
}

// NewTestClient creates a Client for testing with a custom HTTP client and retry config.
func NewTestClient(httpClient *http.Client, retry RetryConfig) *Client {
	return NewTestClientWithToken(httpClient, retry, StaticToken(""))
}

// NewTestClientWithToken is like NewTestClient but with an explicit TokenSource.
func NewTestClientWithToken(httpClient *http.Client, retry RetryConfig, ts TokenSource) *Client {
	if httpClient.Transport == nil {
		httpClient.Transport = newTransport()
	}

	c := &Client{
		httpClient:        httpClient,
		tokenSource:       ts,
		Retry:             retry,
		S3RateLimiter:     ratelimit.NewAdaptiveRateLimiter(0, "s3-test"),
		ServerRateLimiter: ratelimit.NewAdaptiveRateLimiter(0, "server-test"),
	}
	c.registrations.SetLimit(maxConnsPerHost)

	return c
}

// NewTestClientWithStoreDir creates a Client with only storeDir set, for path resolution tests.
func NewTestClientWithStoreDir(storeDir string) *Client {
	return &Client{storeDir: storeDir}
}

// NewTestClientForServer returns a Client whose server requests target serverURL.
func NewTestClientForServer(serverURL string) (*Client, error) {
	baseURL, err := url.Parse(serverURL)
	if err != nil {
		return nil, err //nolint:wrapcheck // test helper
	}

	c := NewTestClient(&http.Client{}, DefaultRetryConfig())
	c.baseURL = baseURL

	return c, nil
}

// UploadMultipart re-exports uploadMultipart for the external test package.
func (c *Client) UploadMultipart(ctx context.Context, r io.Reader, info *MultipartUploadInfo, objectKey string, partSize int) error {
	produce := func(w io.Writer) error {
		_, err := io.Copy(w, r)

		return err //nolint:wrapcheck // the test's own error
	}

	return c.uploadMultipart(ctx, produce, info, objectKey, partSize)
}

// UploadNARWithListing re-exports uploadNARWithListing for the external test package.
func (c *Client) UploadNARWithListing(ctx context.Context, narKey string, narObj PendingObject, lsKey string, lsObj PendingObject, pathInfo *PathInfo) error {
	return c.uploadNARWithListing(ctx, uploadTask{key: narKey, obj: narObj}, &uploadTask{key: lsKey, obj: lsObj}, pathInfo)
}

// SetRegistrationTimeout shortens the bound on one upload registration.
func (c *Client) SetRegistrationTimeout(d time.Duration) {
	c.registrationTimeout = d
}

// NewStallingTransport re-exports newStallingTransport for tests.
func NewStallingTransport(timeout time.Duration, dial func(ctx context.Context, network, addr string) (net.Conn, error)) *http.Transport {
	return newStallingTransport(timeout, dial)
}

// GenerateNarinfoContent re-exports generateNarinfoContent for the external test package.
var GenerateNarinfoContent = generateNarinfoContent //nolint:gochecknoglobals // test-only re-export

// ParseRealisationsJSON re-exports parseRealisationsJSON for the external test package.
var ParseRealisationsJSON = parseRealisationsJSON //nolint:gochecknoglobals // test-only re-export

// RealisationInstallable re-exports realisationInstallable for the external test package.
var RealisationInstallable = realisationInstallable //nolint:gochecknoglobals // test-only re-export

// FloatingInstallable re-exports floatingInstallable for the external test package.
var FloatingInstallable = floatingInstallable //nolint:gochecknoglobals // test-only re-export

// WithFixedOutputs re-exports withFixedOutputs for the external test package.
var WithFixedOutputs = withFixedOutputs //nolint:gochecknoglobals // test-only re-export

// QueryRealisationInfo re-exports queryRealisationInfo for the external test package.
var QueryRealisationInfo = queryRealisationInfo //nolint:gochecknoglobals // test-only re-export
