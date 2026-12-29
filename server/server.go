package server

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Mic92/niks3/ratelimit"
	"github.com/Mic92/niks3/server/oidc"
	"github.com/Mic92/niks3/server/pg"
	"github.com/Mic92/niks3/server/signing"
	"github.com/jackc/pgx/v5/pgxpool"
	minio "github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

type options struct {
	DBConnectionString string
	// DBRDSIAMRegion, when set, makes every database connection authenticate
	// with an RDS IAM token for this region.
	DBRDSIAMRegion string
	HTTPAddr       string

	S3Endpoint string
	// S3PublicURL, when set, is the externally reachable S3 base URL
	// (scheme://host[:port]) used for presigned URLs handed to clients,
	// while S3Endpoint is used for the server's own S3 traffic.
	S3PublicURL    string
	S3AccessKey    string
	S3SecretKey    string
	S3UseSSL       bool
	S3UseIAM       bool
	S3Bucket       string
	S3Prefix       string
	S3Region       string
	S3BucketLookup minio.BucketLookupType
	S3Concurrency  int
	S3RateLimit    float64

	APIToken string

	SignKeyPaths    []string
	SignProgram     string
	SignPublicKey   string
	CacheURL        string
	ServerURL       string
	OIDCConfigPath  string
	EnableReadProxy bool

	// ReadRedirectTTL > 0 redirects NAR reads to presigned S3 URLs with this
	// lifetime instead of streaming them. Requires EnableReadProxy.
	ReadRedirectTTL time.Duration

	// MaxNarSize is the maximum uncompressed NAR size in bytes accepted for
	// upload. 0 means unlimited.
	MaxNarSize uint64

	// UpstreamCacheKeyNames lists signing key names of upstream caches.
	// Clients skip non-root closure paths whose signatures match these names.
	UpstreamCacheKeyNames []string

	// CachePriority is advertised in nix-cache-info. Lower wins.
	CachePriority int

	// AbortIncompleteUploadsDays installs a bucket lifecycle rule aborting
	// multipart uploads after this many days. 0 disables it.
	AbortIncompleteUploadsDays int

	// MTLSProxyHeader, when set, names a header the reverse proxy sets to
	MTLSProxySocket string
	// "SUCCESS" after verifying a client certificate (e.g. nginx's
	// $ssl_client_verify). Requests carrying it are accepted without a
	// bearer token. ONLY enable behind a proxy that overrides the header
	// on every request — including failed/anonymous ones.
	MTLSProxyHeader string

	// MTLSSubjectHeader names the header carrying the verified cert's
	// subject DN (e.g. nginx's $ssl_client_s_dn). Used with
	// MTLSBoundSubjects.
	MTLSSubjectHeader string

	// MTLSBoundSubjects restricts mTLS auth to certs whose subject DN
	// matches one of these glob patterns. Empty = any verified cert.
	MTLSBoundSubjects []string

	// MTLSBoundSubjectsRead, when non-empty, gates the read proxy behind
	// mTLS: only clients presenting a cert whose subject DN matches one of
	// these globs may read. Empty = read proxy is public (default).
	MTLSBoundSubjectsRead []string

	// MTLSPinReadRules maps mTLS subject DNs to readable pin globs.
	MTLSPinReadRules []PinReadRule

	// PinReadGrace is the grace period for pin-scoped reads of recently-moved pins.
	PinReadGrace time.Duration

	// TLSCert/TLSKey, when both set, make the server terminate TLS itself
	// instead of expecting a reverse proxy.
	TLSCert string
	TLSKey  string

	// TLSClientCA, when set with TLSCert/TLSKey, enables native mTLS:
	// the server requests and verifies client certs against this CA bundle.
	// The cert subject is checked against MTLSBoundSubjects directly —
	// no proxy headers involved.
	TLSClientCA string

	Debug bool
}

type Service struct {
	Pool        *pgxpool.Pool
	MinioClient *minio.Client
	// PresignClient signs URLs handed out to clients. Same as MinioClient
	// unless a separate public S3 URL is configured.
	PresignClient         *minio.Client
	Bucket                string
	S3Prefix              string
	S3Concurrency         int
	S3RateLimiter         *ratelimit.AdaptiveRateLimiter
	APIToken              string
	SigningKeys           []signing.Signer
	CacheURL              string
	ServerURL             string
	OIDCValidator         *oidc.Validator
	EnableReadProxy       bool
	MTLSProxyHeader       string
	MTLSSubjectHeader     string
	MTLSBoundSubjects     []string
	MTLSBoundSubjectsRead []string
	MTLSPinReadRules      []PinReadRule
	PinReadGrace          time.Duration
	pinSets               pinSets

	// See options.ReadRedirectTTL.
	ReadRedirectTTL time.Duration

	// MaxNarSize is advertised via /api/cache-config and enforced on
	// pending-closure creation. 0 means unlimited.
	MaxNarSize uint64

	// UpstreamCacheKeyNames is advertised via /api/cache-config. Empty
	// disables the client-side upstream cache filter.
	UpstreamCacheKeyNames []string

	// CachePriority is written to nix-cache-info. 0 means defaultCachePriority.
	CachePriority int

	// See options.AbortIncompleteUploadsDays.
	AbortIncompleteUploadsDays int

	// NativeMTLS is set when the server terminates TLS itself with a
	// client CA — mtlsCheck reads r.TLS.PeerCertificates directly
	// instead of trusting proxy headers.
	NativeMTLS bool

	// Streams ends long-lived handlers on shutdown.
	Streams context.Context //nolint:containedctx

	GCTasks *GCTaskStore
	Metrics *Metrics
}

// Close closes the database connection pool.
func (s *Service) Close() {
	s.Pool.Close()
}

const (
	dbConnectionTimeout = 10 * time.Second

	// shutdownTimeout bounds how long we wait for in-flight requests to
	// finish on SIGINT/SIGTERM before forcing the connections closed. Kept
	// short so orchestrators don't escalate to SIGKILL; large NAR streams
	// that exceed it are dropped rather than holding up the shutdown.
	shutdownTimeout = 10 * time.Second
)

// NewPresignClient returns a client for signing client-facing URLs against
// publicURL (http(s)://host[:port]). Presigning is offline as long as the
// region is known, so the bucket region is resolved via the internal client
// up front, so the public host need not be reachable from the server.
func NewPresignClient(
	ctx context.Context,
	internal *minio.Client,
	creds *credentials.Credentials,
	publicURL, bucket, region string,
	lookup minio.BucketLookupType,
) (*minio.Client, error) {
	u, err := url.Parse(publicURL)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || (u.Path != "" && u.Path != "/") {
		return nil, fmt.Errorf("invalid S3 public URL %q: expected http(s)://host[:port]", publicURL)
	}

	if region == "" {
		region, err = internal.GetBucketLocation(ctx, bucket)
		if err != nil {
			return nil, fmt.Errorf("failed to look up bucket region for presigning: %w", err)
		}
	}

	client, err := minio.New(u.Host, &minio.Options{
		Creds:        creds,
		Secure:       u.Scheme == "https",
		Region:       region,
		BucketLookup: lookup,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create presign s3 client: %w", err)
	}

	return client, nil
}

func connectDB(ctx context.Context, opts *options) (*pgxpool.Pool, error) {
	var dbOpts []pg.Option
	if opts.DBRDSIAMRegion != "" {
		dbOpts = append(dbOpts, pg.WithRDSIAMAuth(opts.DBRDSIAMRegion))
	}

	pool, err := pg.Connect(ctx, opts.DBConnectionString, dbOpts...)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to database: %w", err)
	}

	return pool, nil
}

func runServer(opts *options) error {
	ctx, cancel := context.WithTimeout(context.Background(), dbConnectionTimeout)
	defer cancel()

	pool, err := connectDB(ctx, opts)
	if err != nil {
		return err
	}
	defer pool.Close()

	var creds *credentials.Credentials
	if opts.S3UseIAM {
		creds = credentials.NewIAM("")
	} else {
		creds = credentials.NewStaticV4(opts.S3AccessKey, opts.S3SecretKey, "")
	}

	minioClient, err := minio.New(opts.S3Endpoint, &minio.Options{
		Creds:        creds,
		Secure:       opts.S3UseSSL,
		Region:       opts.S3Region,
		BucketLookup: opts.S3BucketLookup,
	})
	if err != nil {
		return fmt.Errorf("failed to create minio s3 client: %w", err)
	}

	presignClient := minioClient
	if opts.S3PublicURL != "" {
		presignClient, err = NewPresignClient(ctx, minioClient, creds,
			opts.S3PublicURL, opts.S3Bucket, opts.S3Region, opts.S3BucketLookup)
		if err != nil {
			return err
		}
	}

	service := &Service{
		Pool:                       pool,
		MinioClient:                minioClient,
		PresignClient:              presignClient,
		Bucket:                     opts.S3Bucket,
		S3Prefix:                   opts.S3Prefix,
		S3Concurrency:              opts.S3Concurrency,
		S3RateLimiter:              ratelimit.NewAdaptiveRateLimiter(opts.S3RateLimit, "s3"),
		APIToken:                   opts.APIToken,
		MTLSProxyHeader:            opts.MTLSProxyHeader,
		MTLSSubjectHeader:          opts.MTLSSubjectHeader,
		MTLSBoundSubjects:          opts.MTLSBoundSubjects,
		MTLSBoundSubjectsRead:      opts.MTLSBoundSubjectsRead,
		MTLSPinReadRules:           opts.MTLSPinReadRules,
		PinReadGrace:               opts.PinReadGrace,
		CacheURL:                   opts.CacheURL,
		ServerURL:                  opts.ServerURL,
		MaxNarSize:                 opts.MaxNarSize,
		UpstreamCacheKeyNames:      opts.UpstreamCacheKeyNames,
		CachePriority:              opts.CachePriority,
		AbortIncompleteUploadsDays: opts.AbortIncompleteUploadsDays,
		GCTasks:                    NewGCTaskStore(),
		Metrics:                    NewMetrics(),
	}

	// Initialize OIDC validator if configured
	if opts.OIDCConfigPath != "" {
		oidcCfg, err := oidc.LoadConfig(opts.OIDCConfigPath)
		if err != nil {
			return fmt.Errorf("failed to load OIDC config: %w", err)
		}

		initCtx, initCancel := context.WithTimeout(context.Background(), 30*time.Second)
		validator, err := oidc.NewValidator(initCtx, oidcCfg)

		initCancel()

		if err != nil {
			return fmt.Errorf("failed to initialize OIDC validator: %w", err)
		}

		service.OIDCValidator = validator

		slog.Info("OIDC authentication enabled", "config", opts.OIDCConfigPath)
	}

	// Load signing keys
	if len(opts.SignKeyPaths) == 0 && opts.SignProgram == "" {
		slog.Warn("No signing keys configured; narinfo signing will rely on CA entries only (if any)")
	} else {
		service.SigningKeys = make([]signing.Signer, 0, len(opts.SignKeyPaths))
	}

	for _, path := range opts.SignKeyPaths {
		key, err := signing.LoadKeyFromFile(path)
		if err != nil {
			return fmt.Errorf("failed to load signing key from %s: %w", path, err)
		}

		service.SigningKeys = append(service.SigningKeys, key)
		slog.Info("Loaded signing key", "name", key.Name, "path", path)
	}

	if opts.SignProgram != "" {
		signer, err := signing.NewExternalSigner(opts.SignProgram, opts.SignPublicKey)
		if err != nil {
			return fmt.Errorf("failed to configure external signer: %w", err)
		}

		defer signer.Close()

		service.SigningKeys = append(service.SigningKeys, signer)
		slog.Info("Configured external signer", "program", opts.SignProgram)
	}

	// Initialize the bucket with nix-cache-info if it doesn't exist
	// Use a 30-second timeout to prevent hanging indefinitely
	initCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := service.InitializeBucket(initCtx); err != nil {
		return fmt.Errorf("failed to initialize bucket: %w", err)
	}

	service.ensureAbortUploadsRule(initCtx)

	metricsCtx, stopMetrics := context.WithCancel(context.Background())
	defer stopMetrics()
	service.StartInventoryRefresh(metricsCtx)

	streams, stopStreams := context.WithCancel(context.Background())
	service.Streams = streams

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", service.HealthCheckHandler)
	mux.HandleFunc("GET /healthz", service.HealthCheckHandler)
	mux.HandleFunc("GET /readyz", service.ReadinessHandler)
	mux.Handle("GET /metrics", service.Metrics.Handler())
	mux.HandleFunc("GET /api/cache-config", service.CacheConfigHandler)
	mux.HandleFunc("GET /api/cache-stats", service.CacheStatsHandler)

	service.registerAPIRoutes(mux)

	if opts.EnableReadProxy {
		service.EnableReadProxy = true
		service.ReadRedirectTTL = opts.ReadRedirectTTL
		// Register without method prefix to avoid ServeMux conflicts with
		// auto-generated HEAD routes. The handler rejects non-GET/HEAD itself.
		mux.HandleFunc("/{path...}", service.RequireRead(service.ReadProxyHandler))
		slog.Info("Read proxy enabled — serving cache objects from S3")

		if opts.ReadRedirectTTL > 0 {
			slog.Info("NAR reads redirect to presigned S3 URLs", "ttl", opts.ReadRedirectTTL)
		}
	} else {
		mux.HandleFunc("GET /", service.RootRedirectHandler)
	}

	newServer := func(addr string, handler http.Handler) *http.Server {
		srv := &http.Server{
			Addr:    addr,
			Handler: service.Metrics.Instrument(handler),
			// Bound slowloris on API endpoints. The read proxy replaces the
			// write deadline per request.
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       30 * time.Second,
			WriteTimeout:      60 * time.Second,
			IdleTimeout:       120 * time.Second,
		}
		srv.RegisterOnShutdown(stopStreams)

		return srv
	}

	var handler http.Handler = mux
	if opts.MTLSProxySocket != "" {
		handler = stripHeaders(mux, opts.MTLSProxyHeader, opts.MTLSSubjectHeader)
	}

	endpoints := []endpoint{{server: newServer(opts.HTTPAddr, handler)}}

	if opts.MTLSProxySocket != "" {
		endpoints = append(endpoints, endpoint{
			server: newServer(opts.MTLSProxySocket, mux),
			name:   proxyListenerName,
		})
	}

	if opts.TLSCert != "" {
		tlsCfg, err := serverTLSConfig(opts.TLSClientCA)
		if err != nil {
			return err
		}

		// Fail startup on a bad keypair instead of inside ServeTLS.
		cert, err := tls.LoadX509KeyPair(opts.TLSCert, opts.TLSKey)
		if err != nil {
			return fmt.Errorf("loading TLS keypair: %w", err)
		}

		tlsCfg.Certificates = []tls.Certificate{cert}
		endpoints[0].server.TLSConfig = tlsCfg
		endpoints[0].tls = true
		service.NativeMTLS = opts.TLSClientCA != ""
	}

	// DB pool ping is the watchdog liveness signal.
	return serveWithGracefulShutdown(endpoints, service.Pool.Ping)
}

// proxyListenerName is the FileDescriptorName= of the proxy socket.
const proxyListenerName = "proxy"

type endpoint struct {
	server *http.Server
	tls    bool
	// name picks the socket-activated fd; empty takes whichever is left.
	name string
	ln   net.Listener
}

// stripHeaders drops headers a client could forge to pass as the proxy.
func stripHeaders(next http.Handler, names ...string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for _, n := range names {
			r.Header.Del(n)
		}

		next.ServeHTTP(w, r)
	})
}

// serveWithGracefulShutdown runs the HTTP servers until a SIGINT/SIGTERM
// arrives, then drains in-flight requests within shutdownTimeout.
func serveWithGracefulShutdown(endpoints []endpoint, healthCheck func(context.Context) error) error {
	if err := bindEndpoints(endpoints); err != nil {
		return err
	}

	sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	return serve(sigCtx, endpoints, healthCheck)
}

// serve runs the HTTP servers on their listeners until shutdownCtx is done,
// then drains in-flight requests within shutdownTimeout. Split out from
// serveWithGracefulShutdown so tests can supply their own listeners and drive
// shutdown without sending real signals.
func serve(shutdownCtx context.Context, endpoints []endpoint, healthCheck func(context.Context) error) error {
	serveErr := make(chan error, len(endpoints))

	for _, ep := range endpoints {
		go func() {
			serveErr <- serveListener(ep.server, ep.ln, ep.tls)
		}()
	}

	// Listeners are bound, so we are ready to accept connections.
	notifySystemd("READY=1")

	if interval := watchdogInterval(); interval > 0 && healthCheck != nil {
		slog.Info("systemd watchdog enabled", "interval", interval)

		wdCtx, wdCancel := context.WithCancel(shutdownCtx)
		defer wdCancel()

		go runWatchdog(wdCtx, interval, healthCheck)
	}

	select {
	case err := <-serveErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("failed to start server: %w", err)
		}

		return nil
	case <-shutdownCtx.Done():
		slog.Info("Shutdown signal received, draining in-flight requests", "timeout", shutdownTimeout)
		notifySystemd("STOPPING=1")
	}

	//nolint:contextcheck // drain context is intentionally independent of the shutdown signal
	return drain(endpoints)
}

// bindEndpoints gives every endpoint a socket-activated fd or binds its address.
// An address starting with "/" is a unix socket.
func bindEndpoints(endpoints []endpoint) error {
	activated, err := systemdListeners()
	if err != nil {
		return err
	}

	take := func(name string) net.Listener {
		for i, l := range activated {
			if name == "" || l.name == name {
				activated = append(activated[:i], activated[i+1:]...)

				return l.ln
			}
		}

		return nil
	}

	for i := range endpoints {
		if endpoints[i].name != "" {
			endpoints[i].ln = take(endpoints[i].name)
		}
	}

	for i := range endpoints {
		if endpoints[i].name == "" {
			endpoints[i].ln = take("")
		}
	}

	closeAll := func() {
		for _, l := range activated {
			_ = l.ln.Close()
		}

		for _, ep := range endpoints {
			if ep.ln != nil {
				_ = ep.ln.Close()
			}
		}
	}

	for i := range endpoints {
		ep := &endpoints[i]
		if ep.ln != nil {
			slog.Info("Using socket-activated listener", "address", ep.ln.Addr())

			continue
		}

		network := "tcp"
		if strings.HasPrefix(ep.server.Addr, "/") {
			network = "unix"
		}

		ln, err := net.Listen(network, ep.server.Addr) //nolint:noctx // listener lives for the whole server lifetime
		if err != nil {
			closeAll()

			return fmt.Errorf("failed to listen on %s: %w", ep.server.Addr, err)
		}

		ep.ln = ln
	}

	for _, l := range activated {
		slog.Warn("Unused socket-activated fd", "name", l.name)
		_ = l.ln.Close()
	}

	return nil
}

func serveListener(server *http.Server, ln net.Listener, useTLS bool) error {
	if useTLS {
		slog.Info("Starting HTTPS server", "address", ln.Addr(), "mtls", server.TLSConfig.ClientAuth != 0)

		// Certificates were loaded into TLSConfig before readiness was signalled.
		return server.ServeTLS(ln, "", "") //nolint:wrapcheck // classified by caller (ErrServerClosed vs real failure)
	}

	slog.Info("Starting HTTP server", "address", ln.Addr())

	return server.Serve(ln) //nolint:wrapcheck // classified by caller (ErrServerClosed vs real failure)
}

// drain gives in-flight requests up to shutdownTimeout to finish, then
// force-closes anything left so the process exits promptly. The drain context
// is detached on purpose so it survives the cancelled shutdown signal.
func drain(endpoints []endpoint) error {
	drainCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	errs := make(chan error, len(endpoints))

	for _, ep := range endpoints {
		go func() {
			if err := ep.server.Shutdown(drainCtx); err == nil {
				errs <- nil

				return
			}

			slog.Warn("Graceful shutdown timed out, forcing close", "address", ep.server.Addr)

			if err := ep.server.Close(); err != nil {
				errs <- fmt.Errorf("failed to force-close server: %w", err)

				return
			}

			errs <- nil
		}()
	}

	var out error

	for range endpoints {
		out = errors.Join(out, <-errs)
	}

	return out
}

// defaultCachePriority sorts before cache.nixos.org (40).
const defaultCachePriority = 30

// InitializeBucket uploads nix-cache-info and the landing page. Both are
// rewritten on every start so configuration changes take effect.
func (s *Service) InitializeBucket(ctx context.Context) error {
	storeDir := os.Getenv("NIX_STORE_DIR")
	if storeDir == "" {
		storeDir = "/nix/store"
	}

	priority := s.CachePriority
	if priority == 0 {
		priority = defaultCachePriority
	}

	cacheInfo := fmt.Sprintf("StoreDir: %s\nWantMassQuery: 1\nPriority: %d\n", storeDir, priority)

	if err := s.S3RateLimiter.Wait(ctx); err != nil {
		return fmt.Errorf("uploading nix-cache-info: %w", err)
	}

	err := s.putSmallObject(ctx, "nix-cache-info", []byte(cacheInfo), "text/plain")
	if err != nil {
		if isRateLimitError(err) {
			s.S3RateLimiter.RecordThrottle()
		}

		return fmt.Errorf("uploading nix-cache-info: %w", err)
	}

	s.S3RateLimiter.RecordSuccess()

	if s.CacheURL != "" {
		s.uploadLandingPage(ctx)
	}

	return nil
}

// registerAPIRoutes adds the authenticated API endpoints to mux.
func (s *Service) registerAPIRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /api/pending_closures", s.RequireScope(oidc.ScopeWrite, s.CreatePendingClosureHandler))
	mux.HandleFunc("DELETE /api/pending_closures", s.RequireScope(oidc.ScopeAdmin, s.CleanupPendingClosuresHandler))
	mux.HandleFunc("POST /api/pending_closures/{id}/sign", s.RequireScope(oidc.ScopeWrite, s.SignNarinfosHandler))
	mux.HandleFunc("POST /api/pending_closures/{id}/complete", s.RequireScope(oidc.ScopeWrite, s.CommitPendingClosureHandler))
	mux.HandleFunc("POST /api/pushes", s.RequireScope(oidc.ScopeWrite, s.CreatePushHandler))
	mux.HandleFunc("POST /api/pushes/{id}/complete", s.RequireScope(oidc.ScopeWrite, s.CompletePushHandler))
	mux.HandleFunc("POST /api/pushes/{id}/sign", s.RequireScope(oidc.ScopeWrite, s.SignNarinfosHandler))
	mux.HandleFunc("POST /api/multipart/complete", s.RequireScope(oidc.ScopeWrite, s.CompleteMultipartUploadHandler))
	mux.HandleFunc("POST /api/uploads/complete", s.RequireScope(oidc.ScopeWrite, s.CompleteUploadHandler))
	mux.HandleFunc("POST /api/uploads/skipped", s.RequireScope(oidc.ScopeWrite, s.SkippedUploadsHandler))
	mux.HandleFunc("POST /api/multipart/request-parts", s.RequireScope(oidc.ScopeWrite, s.RequestMorePartsHandler))
	mux.HandleFunc("POST /api/closures/exists", s.RequireScope(oidc.ScopeWrite, s.ClosuresExistHandler))
	mux.HandleFunc("POST /api/objects/exists", s.RequireScope(oidc.ScopeWrite, s.ObjectsExistHandler))
	mux.HandleFunc("POST /api/objects/present", s.RequireScope(oidc.ScopeWrite, s.PresentHandler))
	mux.HandleFunc("POST /api/farm/lead", s.RequireScope(oidc.ScopeWrite, s.LeadHandler))
	mux.HandleFunc("GET /api/closures/{key}", s.RequireScope(oidc.ScopeWrite, s.GetClosureHandler))
	mux.HandleFunc("DELETE /api/closures", s.RequireScope(oidc.ScopeAdmin, s.CleanupClosuresOlder))
	mux.HandleFunc("GET /api/gc/status", s.RequireScope(oidc.ScopeAdmin, s.GCStatusHandler))
	mux.HandleFunc("GET /api/pins", s.RequireScope(oidc.ScopeWrite, s.ListPinsHandler))
	mux.HandleFunc("POST /api/pins/{name}", s.RequireScope(oidc.ScopeWrite, s.CreatePinHandler))
	mux.HandleFunc("DELETE /api/pins/{name}", s.RequireScope(oidc.ScopeAdmin, s.DeletePinHandler))
}

// logAuthFailure logs detailed information about an authentication failure.
func (s *Service) logAuthFailure(token string, oidcErr *oidc.ValidationError) {
	// Truncate token for logging (show first and last 10 chars)
	tokenPreview := token
	if len(token) > 25 {
		tokenPreview = token[:10] + "..." + token[len(token)-10:]
	}

	switch {
	case oidcErr != nil:
		// Log OIDC-specific failure details
		slog.Warn(
			"Authentication failed",
			"token_preview", tokenPreview,
			"token_length", len(token),
			"oidc_error", oidcErr.Reason,
			"oidc_provider", oidcErr.Provider,
		)
		// Log claims if available (helps debug bound_claims/bound_subject mismatches)
		if oidcErr.Claims != nil {
			slog.Debug("OIDC token claims", "claims", oidcErr.Claims)
		}
	case s.OIDCValidator != nil:
		// OIDC configured but we didn't get a ValidationError (shouldn't happen normally)
		slog.Warn(
			"Authentication failed",
			"token_preview", tokenPreview,
			"token_length", len(token),
			"reason", "token did not match OIDC or static API token",
		)
	default:
		// No OIDC configured, just static token mismatch
		slog.Warn(
			"Authentication failed",
			"token_preview", tokenPreview,
			"token_length", len(token),
			"reason", "static API token mismatch",
		)
	}
}

// uploadLandingPage generates and uploads the landing page to S3.
func (s *Service) uploadLandingPage(ctx context.Context) {
	landingHTML, err := s.GenerateLandingPage(s.CacheURL)
	if err != nil {
		slog.Warn("Failed to generate landing page", "error", err)

		return
	}

	// Wait for rate limiter
	if err := s.S3RateLimiter.Wait(ctx); err != nil {
		slog.Warn("Rate limiter context canceled for landing page upload", "error", err)

		return
	}

	err = s.putSmallObject(ctx, "index.html", []byte(landingHTML), "text/html; charset=utf-8")
	if err != nil {
		if isRateLimitError(err) {
			s.S3RateLimiter.RecordThrottle()
		}

		slog.Warn("Failed to upload landing page", "error", err)

		return
	}

	s.S3RateLimiter.RecordSuccess()
	slog.Info("Uploaded landing page to bucket", "bucket", s.Bucket)
}
