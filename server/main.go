package server

import (
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	minio "github.com/minio/minio-go/v7"
)

// parseBucketLookup maps a string ("auto", "dns", "path") to a
// minio.BucketLookupType. "dns" forces virtual-host-style addressing
// (<bucket>.<endpoint>), required by some S3-compatible providers
// (e.g. CoreWeave) that reject path-style requests.
func parseBucketLookup(value string) (minio.BucketLookupType, error) {
	switch strings.ToLower(value) {
	case "", "auto":
		return minio.BucketLookupAuto, nil
	case "dns":
		return minio.BucketLookupDNS, nil
	case "path":
		return minio.BucketLookupPath, nil
	default:
		return minio.BucketLookupAuto, fmt.Errorf("invalid bucket lookup %q: want auto, dns, or path", value)
	}
}

func getEnvOrDefault(key, defaultValue string) string {
	if value, ok := os.LookupEnv(key); ok {
		return value
	}

	return defaultValue
}

// getEnvOrDefaultBool treats any value other than "true" as false.
func getEnvOrDefaultBool(key string, defaultValue bool) bool {
	if value, ok := os.LookupEnv(key); ok {
		return value == "true"
	}

	return defaultValue
}

func getEnvOrDefaultInt(key string, defaultValue int) int {
	if value, ok := os.LookupEnv(key); ok {
		if intVal, err := strconv.Atoi(value); err == nil {
			return intVal
		}
	}

	return defaultValue
}

func getEnvOrDefaultFloat(key string, defaultValue float64) float64 {
	if value, ok := os.LookupEnv(key); ok {
		if floatVal, err := strconv.ParseFloat(value, 64); err == nil {
			return floatVal
		}
	}

	return defaultValue
}

func getEnvOrDefaultDuration(key string, defaultValue time.Duration) (time.Duration, error) {
	value := os.Getenv(key)
	if value == "" {
		return defaultValue, nil
	}

	duration, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("invalid %s: %w", key, err)
	}

	return duration, nil
}

func readSecretFile(path string) (string, error) {
	if path == "" {
		return "", nil
	}

	content, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("failed to read file: %w", err)
	}

	return strings.TrimSpace(string(content)), nil
}

// resolveDBConnectionString returns "" when PG* variables are set. pgx reads
// those itself.
func resolveDBConnectionString(flagValue, file string, lookupEnv func(string) (string, bool)) (string, error) {
	if flagValue != "" {
		return flagValue, nil
	}

	if file != "" {
		dsn, err := readSecretFile(file)
		if err != nil {
			return "", fmt.Errorf("failed to read --db-file: %w", err)
		}

		if dsn == "" {
			return "", fmt.Errorf("--db-file %s is empty", file)
		}

		return dsn, nil
	}

	for _, k := range []string{"PGHOST", "PGSERVICE"} {
		if v, _ := lookupEnv(k); v != "" {
			return "", nil
		}
	}

	return "", errors.New("missing database configuration: set --db, --db-file or PGHOST")
}

const (
	minAPITokenLength    = 36
	defaultS3Concurrency = 100

	// maxReadRedirectTTL is the longest lifetime SigV4 allows a presigned URL.
	maxReadRedirectTTL = 7 * 24 * time.Hour
)

// stringSliceFlag implements flag.Value for repeatable string flags.
type stringSliceFlag []string

func (s *stringSliceFlag) String() string {
	return strings.Join(*s, ", ")
}

func (s *stringSliceFlag) Set(value string) error {
	*s = append(*s, value)

	return nil
}

func validateReadRedirect(opts *options) error {
	if opts.ReadRedirectTTL == 0 {
		return nil
	}

	if !opts.EnableReadProxy {
		return errors.New("--read-redirect-ttl requires --enable-read-proxy")
	}

	if opts.ReadRedirectTTL < time.Second || opts.ReadRedirectTTL > maxReadRedirectTTL {
		return fmt.Errorf("--read-redirect-ttl must be between 1s and %s", maxReadRedirectTTL)
	}

	return nil
}

func validateTLSOptions(opts *options) error {
	if (opts.TLSCert == "") != (opts.TLSKey == "") {
		return errors.New("--tls-cert and --tls-key must be set together")
	}

	if opts.MTLSProxySocket != "" && (opts.MTLSProxyHeader == "" || !strings.HasPrefix(opts.MTLSProxySocket, "/")) {
		return errors.New("--mtls-proxy-socket needs --mtls-proxy-header and an absolute path")
	}

	if opts.TLSClientCA != "" && opts.TLSCert == "" {
		return errors.New("--tls-client-ca requires --tls-cert and --tls-key")
	}

	if opts.TLSClientCA != "" && opts.MTLSProxyHeader != "" {
		return errors.New("--tls-client-ca and --mtls-proxy-header are mutually exclusive")
	}

	if len(opts.MTLSPinReadRules) > 0 && len(opts.MTLSBoundSubjects) == 0 {
		return errors.New("--mtls-read-pin requires --mtls-bound-subject")
	}

	return nil
}

func registerMTLSFlags(opts *options) error {
	pinReadGrace, err := getEnvOrDefaultDuration("NIKS3_PIN_READ_GRACE", time.Hour)
	if err != nil {
		return err
	}

	flag.StringVar(&opts.MTLSProxyHeader, "mtls-proxy-header", getEnvOrDefault("NIKS3_MTLS_PROXY_HEADER", ""),
		"Header set to SUCCESS by the reverse proxy after mTLS client cert verification (e.g. X-SSL-Client-Verify). Requests with it skip bearer auth")
	flag.StringVar(&opts.MTLSProxySocket, "mtls-proxy-socket", getEnvOrDefault("NIKS3_MTLS_PROXY_SOCKET", ""),
		"Unix socket only the reverse proxy can reach. With --mtls-proxy-header, the header is trusted only there and stripped on --http-addr. A socket-activated fd named \"proxy\" is used for it")
	flag.StringVar(&opts.MTLSSubjectHeader, "mtls-subject-header", getEnvOrDefault("NIKS3_MTLS_SUBJECT_HEADER", "X-SSL-Client-Dn"),
		"Header carrying the verified cert's subject DN, used with --mtls-bound-subject")

	flag.Var((*stringSliceFlag)(&opts.MTLSBoundSubjects), "mtls-bound-subject",
		"Restrict mTLS write auth to certs whose subject DN matches this glob. Repeat for multiple patterns")
	flag.Var((*stringSliceFlag)(&opts.MTLSBoundSubjectsRead), "mtls-bound-subject-read",
		"Gate the read proxy behind mTLS for certs whose subject DN matches this glob. Repeat for multiple patterns. Empty = public reads")
	flag.Var((*pinReadRulesFlag)(&opts.MTLSPinReadRules), "mtls-read-pin",
		"Let certificates read only what a pin reaches, as <subject-glob>=<pin-glob>. {cn} in the pin glob stands for the common name. Repeatable")
	flag.DurationVar(&opts.PinReadGrace, "pin-read-grace", pinReadGrace,
		"How long the previous target of a pin stays readable after the pin moves, unless it moves again")

	return nil
}

// registerBucketFlags registers the flags for what the server writes to and
// serves from the bucket.
func registerBucketFlags(opts *options) error {
	readRedirectTTL, err := getEnvOrDefaultDuration("NIKS3_READ_REDIRECT_TTL", 0)
	if err != nil {
		return err
	}

	flag.IntVar(&opts.CachePriority, "cache-priority", getEnvOrDefaultInt("NIKS3_CACHE_PRIORITY", defaultCachePriority),
		"Priority advertised in nix-cache-info. Lower is preferred (cache.nixos.org uses 40)")
	flag.IntVar(&opts.AbortIncompleteUploadsDays, "abort-incomplete-uploads-days",
		getEnvOrDefaultInt("NIKS3_ABORT_INCOMPLETE_UPLOADS_DAYS", defaultAbortIncompleteUploadsDays),
		"Install a bucket lifecycle rule aborting multipart uploads after this many days. 0 disables it")
	flag.BoolVar(&opts.EnableReadProxy, "enable-read-proxy",
		getEnvOrDefaultBool("NIKS3_ENABLE_READ_PROXY", false),
		"Serve cache objects by proxying reads from S3 (for private buckets)")
	flag.DurationVar(&opts.ReadRedirectTTL, "read-redirect-ttl", readRedirectTTL,
		"Answer NAR reads with a redirect to a presigned S3 URL valid for this long (e.g. 15m) instead of "+
			"streaming them. Requires --enable-read-proxy. 0 disables")

	return nil
}

func registerUpstreamCacheKeyNames(opts *options) {
	keyNames := (*stringSliceFlag)(&opts.UpstreamCacheKeyNames)

	if envKeys := getEnvOrDefault("NIKS3_UPSTREAM_CACHE_KEY_NAMES", ""); envKeys != "" {
		for key := range strings.FieldsSeq(envKeys) {
			_ = keyNames.Set(key)
		}
	}

	flag.Var(keyNames, "upstream-cache-key-name",
		"Signing key name of an upstream cache (e.g. cache.nixos.org-1). Clients skip non-root paths signed by these keys. Repeatable")
}

func validateOptions(opts *options) error {
	for _, key := range opts.UpstreamCacheKeyNames {
		if key == "" || strings.Contains(key, ":") {
			return fmt.Errorf("invalid --upstream-cache-key-name %q: expected a key name without colon", key)
		}
	}

	if (opts.SignProgram == "") != (opts.SignPublicKey == "") {
		return errors.New("--sign-program and --sign-public-key must be set together")
	}

	return nil
}

func parseArgs() (*options, error) {
	var opts options

	maxNarSize := ""

	dbFile := ""
	s3AccessKeyPath := ""
	s3SecretKeyPath := ""
	apiTokenPath := ""
	s3BucketLookup := ""

	flag.StringVar(&opts.DBConnectionString, "db", getEnvOrDefault("NIKS3_DB", ""),
		"Postgres connection string, see https://pkg.go.dev/github.com/lib/pq#hdr-Connection_String_Parameters. "+
			"When empty, libpq PG* environment variables are used")
	flag.StringVar(&dbFile, "db-file", getEnvOrDefault("NIKS3_DB_FILE", ""),
		"Path to file containing the Postgres connection string (e.g. a mounted Kubernetes secret)")
	flag.StringVar(&opts.DBRDSIAMRegion, "db-rds-iam-region", getEnvOrDefault("NIKS3_DB_RDS_IAM_REGION", ""),
		"Authenticate to Postgres with RDS IAM tokens for this AWS region instead of a password. "+
			"Credentials come from the default AWS chain (e.g. IRSA or EKS Pod Identity)")
	flag.StringVar(&opts.HTTPAddr, "http-addr", getEnvOrDefault("NIKS3_HTTP_ADDR", ":5751"), "HTTP address to listen on")
	flag.StringVar(&opts.S3Endpoint, "s3-endpoint", getEnvOrDefault("NIKS3_S3_ENDPOINT", ""), "S3 endpoint")
	flag.StringVar(&opts.S3PublicURL, "s3-public-url", getEnvOrDefault("NIKS3_S3_PUBLIC_URL", ""),
		"Externally reachable S3 base URL (http(s)://host[:port]) used in presigned URLs handed to clients. "+
			"Defaults to --s3-endpoint. Set this when the server reaches S3 via an internal address")
	flag.StringVar(&opts.S3AccessKey, "s3-access-key", getEnvOrDefault("NIKS3_S3_ACCESS_KEY", ""), "S3 access key")
	flag.StringVar(&opts.S3SecretKey, "s3-secret-key", getEnvOrDefault("NIKS3_S3_SECRET_KEY", ""), "S3 secret key")
	flag.BoolVar(&opts.S3UseSSL, "s3-use-ssl", getEnvOrDefaultBool("NIKS3_S3_USE_SSL", true), "Use SSL for S3")
	flag.BoolVar(&opts.S3UseIAM, "s3-use-iam", getEnvOrDefaultBool("NIKS3_S3_USE_IAM", false),
		"Use IAM credentials from the environment (IRSA, EC2 instance profile, etc.) instead of static keys")
	flag.StringVar(&opts.S3Bucket, "s3-bucket", getEnvOrDefault("NIKS3_S3_BUCKET", ""), "S3 bucket name")
	flag.StringVar(&opts.S3Prefix, "s3-prefix", getEnvOrDefault("NIKS3_S3_PREFIX", ""), "S3 prefix within the bucket")
	flag.StringVar(&opts.S3Region, "s3-region", getEnvOrDefault("NIKS3_S3_REGION", ""), "S3 region override (e.g., us-east-1, auto)")
	flag.StringVar(&s3BucketLookup, "s3-bucket-lookup", getEnvOrDefault("NIKS3_S3_BUCKET_LOOKUP", "auto"),
		"S3 bucket addressing style: auto (default), dns (virtual-host, e.g. CoreWeave), or path")
	flag.StringVar(&s3AccessKeyPath, "s3-access-key-path", getEnvOrDefault("NIKS3_S3_ACCESS_KEY_PATH", ""),
		"Path to file containing S3 access key")
	flag.StringVar(&s3SecretKeyPath, "s3-secret-key-path", getEnvOrDefault("NIKS3_S3_SECRET_KEY_PATH", ""),
		"Path to file containing S3 secret key")
	flag.StringVar(&opts.APIToken, "api-token", getEnvOrDefault("NIKS3_API_TOKEN", ""), "API token for authentication")
	flag.StringVar(&apiTokenPath, "api-token-path", getEnvOrDefault("NIKS3_API_TOKEN_PATH", ""), "API token file path")
	flag.StringVar(&opts.CacheURL, "cache-url", getEnvOrDefault("NIKS3_CACHE_URL", ""),
		"Public cache URL for the landing page (e.g., https://cache.example.com)")
	flag.StringVar(&opts.ServerURL, "server-url", getEnvOrDefault("NIKS3_SERVER_URL", ""),
		"Public niks3 server URL the landing page fetches cache stats from (e.g., https://niks3.example.com). "+
			"Defaults to a same-origin relative path")
	flag.StringVar(&opts.OIDCConfigPath, "oidc-config", getEnvOrDefault("NIKS3_OIDC_CONFIG", ""),
		"Path to OIDC configuration file (JSON format)")
	flag.IntVar(&opts.S3Concurrency, "s3-concurrency", getEnvOrDefaultInt("NIKS3_S3_CONCURRENCY", defaultS3Concurrency),
		"Maximum concurrent S3 operations (default: 100)")
	flag.Float64Var(&opts.S3RateLimit, "s3-rate-limit", getEnvOrDefaultFloat("NIKS3_S3_RATE_LIMIT", 0),
		"Initial S3 requests per second (0 = unlimited, adapts on 429)")

	if err := registerMTLSFlags(&opts); err != nil {
		return nil, err
	}

	flag.StringVar(&opts.TLSCert, "tls-cert", getEnvOrDefault("NIKS3_TLS_CERT", ""),
		"TLS certificate. When set with --tls-key the server terminates TLS itself instead of expecting a reverse proxy")
	flag.StringVar(&opts.TLSKey, "tls-key", getEnvOrDefault("NIKS3_TLS_KEY", ""), "TLS private key")
	flag.StringVar(&opts.TLSClientCA, "tls-client-ca", getEnvOrDefault("NIKS3_TLS_CLIENT_CA", ""),
		"CA bundle for native mTLS client cert verification. Subjects are checked against --mtls-bound-subject")
	flag.StringVar(&maxNarSize, "max-nar-size", getEnvOrDefault("NIKS3_MAX_NAR_SIZE", ""),
		"Maximum uncompressed NAR size accepted for upload (e.g. 2G, 512M). Empty or 0 means unlimited")

	registerUpstreamCacheKeyNames(&opts)

	if err := registerBucketFlags(&opts); err != nil {
		return nil, err
	}

	flag.BoolVar(&opts.Debug, "debug", getEnvOrDefaultBool("NIKS3_DEBUG", false),
		"Enable debug logging (may leak sensitive information)")

	if opts.Debug {
		slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
			Level: slog.LevelDebug,
		})))
	}

	// Parse signing key paths from environment variable (space-separated for backward compatibility)
	signKeyPaths := (*stringSliceFlag)(&opts.SignKeyPaths)

	if envPaths := getEnvOrDefault("NIKS3_SIGN_KEY_PATHS", ""); envPaths != "" {
		for path := range strings.FieldsSeq(envPaths) {
			if err := signKeyPaths.Set(path); err != nil {
				return nil, fmt.Errorf("failed to parse NIKS3_SIGN_KEY_PATHS: %w", err)
			}
		}
	}

	flag.Var(signKeyPaths, "sign-key-path", "Path to signing key file (can be specified multiple times)")
	flag.StringVar(&opts.SignProgram, "sign-program", getEnvOrDefault("NIKS3_SIGN_PROGRAM", ""),
		"Executable for signing narinfo batches (requires --sign-public-key)")
	flag.StringVar(&opts.SignPublicKey, "sign-public-key", getEnvOrDefault("NIKS3_SIGN_PUBLIC_KEY", ""),
		"Public key of the signing program in name:base64-public-key format")
	flag.Parse()

	if err := validateOptions(&opts); err != nil {
		return nil, err
	}

	var err error

	if opts.DBConnectionString, err = resolveDBConnectionString(opts.DBConnectionString, dbFile, os.LookupEnv); err != nil {
		return nil, err
	}

	if opts.S3BucketLookup, err = parseBucketLookup(s3BucketLookup); err != nil {
		return nil, err
	}

	if opts.MaxNarSize, err = ParseSize(maxNarSize); err != nil {
		return nil, fmt.Errorf("invalid --max-nar-size: %w", err)
	}

	var secret string

	if secret, err = readSecretFile(s3AccessKeyPath); err != nil {
		return nil, fmt.Errorf("failed to read S3 access key file: %w", err)
	} else if secret != "" {
		opts.S3AccessKey = secret
	}

	if secret, err = readSecretFile(s3SecretKeyPath); err != nil {
		return nil, fmt.Errorf("failed to read S3 secret key file: %w", err)
	} else if secret != "" {
		opts.S3SecretKey = secret
	}

	if secret, err = readSecretFile(apiTokenPath); err != nil {
		return nil, fmt.Errorf("failed to read API token file: %w", err)
	} else if secret != "" {
		opts.APIToken = secret
	}

	if opts.S3Endpoint == "" {
		return nil, errors.New("missing required flag: --s3-endpoint")
	}

	hasStaticKeys := opts.S3AccessKey != "" || opts.S3SecretKey != ""
	if opts.S3UseIAM && hasStaticKeys {
		return nil, errors.New("--s3-use-iam cannot be combined with --s3-access-key / --s3-secret-key")
	}

	if !opts.S3UseIAM {
		if opts.S3AccessKey == "" {
			return nil, errors.New("missing required flag: --s3-access-key or --s3-access-key-path (or use --s3-use-iam)")
		}

		if opts.S3SecretKey == "" {
			return nil, errors.New("missing required flag: --s3-secret-key or --s3-secret-key-path (or use --s3-use-iam)")
		}
	}

	if opts.S3Bucket == "" {
		return nil, errors.New("missing required flag: --s3-bucket")
	}

	// API token is always required (for GC and admin operations)
	if opts.APIToken == "" {
		return nil, errors.New("missing required flag: --api-token or --api-token-path")
	}

	// errgroup.SetLimit(0) blocks forever, and 0 reads like "unlimited".
	if opts.S3Concurrency < 1 {
		return nil, errors.New("--s3-concurrency must be at least 1")
	}

	if err := validateReadRedirect(&opts); err != nil {
		return nil, err
	}

	if err := validateTLSOptions(&opts); err != nil {
		return nil, err
	}

	if len(opts.APIToken) < minAPITokenLength {
		return nil, errors.New("API token must be at least 36 characters long")
	}

	return &opts, nil
}

func Main() {
	opts, err := parseArgs()
	if err != nil {
		slog.Error("Failed to parse args", "error", err)
		os.Exit(1)
	}

	if err := runServer(opts); err != nil {
		slog.Error("Failed to run server", "error", err)
		os.Exit(1)
	}
}
