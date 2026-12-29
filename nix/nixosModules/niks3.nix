{
  config,
  lib,
  pkgs,
  utils,
  ...
}:

let
  cfg = config.services.niks3;
  scopeType = lib.types.enum [
    "read"
    "write"
    "admin"
  ];

  # OIDC provider submodule
  providerModule = lib.types.submodule {
    options = {
      issuer = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        description = ''
          OIDC issuer URL. Must use HTTPS.
          Used to construct discovery URL: {issuer}/.well-known/openid-configuration.
          May be null when bearerTokenFile is set, the issuer is then read from that token.
        '';
        example = "https://token.actions.githubusercontent.com";
      };

      audience = lib.mkOption {
        type = lib.types.str;
        description = ''
          Expected audience claim. Should be your niks3 server URL.
          This must match the audience requested when obtaining the OIDC token.
        '';
        example = "https://niks3.example.com";
      };

      boundClaims = lib.mkOption {
        type = lib.types.attrsOf (lib.types.listOf lib.types.str);
        default = { };
        description = ''
          Claims that must match for authorization. All specified claims must match (AND logic).
          Values support glob patterns (* and ?).
        '';
        example = {
          repository_owner = [ "myorg" ];
          ref = [
            "refs/heads/main"
            "refs/tags/*"
          ];
        };
      };

      boundSubject = lib.mkOption {
        type = lib.types.listOf lib.types.str;
        default = [ ];
        description = ''
          Subject patterns that must match. If set, the 'sub' claim must match one of these patterns.
          Supports glob patterns (* and ?).
        '';
        example = [ "repo:myorg/*:*" ];
      };

      scopes = lib.mkOption {
        type = lib.types.listOf scopeType;
        default = [ "write" ];
        description = "Scopes granted when boundClaims/boundSubject match. Ignored when rules is set.";
      };

      pins = lib.mkOption {
        type = lib.types.listOf lib.types.str;
        default = [ ];
        description = ''
          Pin names (glob patterns) reserved for boundClaims/boundSubject: a pin
          that matches can then only be created or moved by a token this
          provider matches, or by an admin. Other pins still need write only.
          Ignored when rules is set.
        '';
        example = [ "release-*" ];
      };

      rules = lib.mkOption {
        type = lib.types.listOf (
          lib.types.submodule {
            options = {
              boundClaims = lib.mkOption {
                type = lib.types.attrsOf (lib.types.listOf lib.types.str);
                default = { };
                description = "Claims that must all match for this rule. Values may use the globs * and ?.";
              };
              boundSubject = lib.mkOption {
                type = lib.types.listOf lib.types.str;
                default = [ ];
                description = "If set, the sub claim must match one of these patterns. Patterns may use the globs * and ?.";
              };
              scopes = lib.mkOption {
                type = lib.types.nonEmptyListOf scopeType;
                description = "Scopes this rule grants when it matches.";
              };
              pins = lib.mkOption {
                type = lib.types.listOf lib.types.str;
                default = [ ];
                description = "Pin names (glob patterns) reserved for this rule, see the top-level pins.";
              };
            };
          }
        );
        default = [ ];
        description = "Grant scopes per matching rule (union). Replaces top-level boundClaims/boundSubject/scopes.";
        example = lib.literalExpression ''
          [
            { boundSubject = [ "repo:myorg/*:ref:refs/heads/main" ]; scopes = [ "write" ]; }
            { boundSubject = [ "repo:myorg/infra:*" ]; scopes = [ "write" "admin" ]; }
          ]
        '';
      };

      caFile = lib.mkOption {
        type = lib.types.nullOr lib.types.path;
        default = null;
        description = "CA bundle to verify the issuer with, for issuers behind a private CA (e.g. a Kubernetes API server).";
      };

      bearerTokenFile = lib.mkOption {
        type = lib.types.nullOr lib.types.path;
        default = null;
        description = "Bearer token sent when fetching discovery/JWKS, for issuers that require authentication (e.g. a Kubernetes API server).";
      };

      jwksUrl = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        example = "https://kubernetes.default.svc/openid/v1/jwks";
        description = "Fetch signing keys from this URL instead of running discovery against the issuer.";
      };
    };
  };

  # Convert Nix OIDC config to JSON format expected by the server
  oidcConfigJson = pkgs.writeText "niks3-oidc.json" (
    builtins.toJSON (
      {
        providers = lib.mapAttrs (
          _name: provider:
          {
            audience = provider.audience;
          }
          // lib.optionalAttrs (provider.issuer != null) {
            issuer = provider.issuer;
          }
          // lib.optionalAttrs (provider.jwksUrl != null) {
            jwks_url = provider.jwksUrl;
          }
          // (
            if provider.rules != [ ] then
              {
                rules = map (
                  r:
                  {
                    bound_claims = r.boundClaims;
                    bound_subject = r.boundSubject;
                    scopes = r.scopes;
                  }
                  // lib.optionalAttrs (r.pins != [ ]) {
                    inherit (r) pins;
                  }
                ) provider.rules;
              }
            else
              {
                bound_claims = provider.boundClaims;
                bound_subject = provider.boundSubject;
                scopes = provider.scopes;
              }
              // lib.optionalAttrs (provider.pins != [ ]) {
                inherit (provider) pins;
              }
          )
          // lib.optionalAttrs (provider.caFile != null) {
            ca_file = toString provider.caFile;
          }
          // lib.optionalAttrs (provider.bearerTokenFile != null) {
            bearer_token_file = toString provider.bearerTokenFile;
          }
        ) cfg.oidc.providers;
      }
      // lib.optionalAttrs cfg.oidc.allowInsecure {
        allow_insecure = true;
      }
    )
  );

  proxySocket = "/run/niks3/proxy.sock";

  serverArgs = [
    "--db"
    cfg.database.connectionString
    # Fallback bind address; ignored when systemd passes the socket via
    # socket activation.
    "--http-addr"
    cfg.httpAddr
    "--s3-endpoint"
    cfg.s3.endpoint
    "--s3-use-ssl=${lib.boolToString cfg.s3.useSSL}"
    "--s3-bucket-lookup"
    cfg.s3.bucketLookup
    "--api-token-path"
    (toString cfg.apiTokenFile)
  ]
  ++ lib.optionals (cfg.s3.bucket != null) [
    "--s3-bucket"
    cfg.s3.bucket
  ]
  ++ lib.optionals (cfg.s3.prefix != null) [
    "--s3-prefix"
    cfg.s3.prefix
  ]
  ++ lib.optionals (cfg.s3.region != "") [
    "--s3-region"
    cfg.s3.region
  ]
  ++ lib.optionals (cfg.s3.publicUrl != null) [
    "--s3-public-url"
    cfg.s3.publicUrl
  ]
  ++ (
    if cfg.s3.useIAM then
      [ "--s3-use-iam" ]
    else
      [
        "--s3-access-key-path"
        (toString cfg.s3.accessKeyFile)
        "--s3-secret-key-path"
        (toString cfg.s3.secretKeyFile)
      ]
  )
  ++ lib.optionals (cfg.oidc.providers != { }) [
    "--oidc-config"
    (toString oidcConfigJson)
  ]
  ++ lib.optionals cfg.nginx.mtls.enable (
    [
      "--mtls-proxy-header"
      "X-SSL-Client-Verify"
      "--mtls-proxy-socket"
      proxySocket
    ]
    ++ lib.concatMap (s: [
      "--mtls-bound-subject"
      s
    ]) cfg.nginx.mtls.boundSubjects
    ++ lib.concatMap (s: [
      "--mtls-bound-subject-read"
      s
    ]) cfg.nginx.mtls.boundSubjectsRead
    ++ lib.concatMap (s: [
      "--mtls-read-pin"
      s
    ]) cfg.nginx.mtls.readPins
    ++ lib.optionals (cfg.nginx.mtls.readPins != [ ]) [
      "--pin-read-grace"
      cfg.readProxy.pinReadGrace
    ]
  )
  ++ lib.optional cfg.readProxy.enable "--enable-read-proxy"
  ++ lib.optionals (cfg.readProxy.redirectTTL != null) [
    "--read-redirect-ttl"
    cfg.readProxy.redirectTTL
  ]
  ++ lib.optionals (cfg.cacheUrl != null) [
    "--cache-url"
    cfg.cacheUrl
  ]
  ++ lib.optionals (cfg.serverUrl != null) [
    "--server-url"
    cfg.serverUrl
  ]
  ++ lib.optionals (cfg.maxNarSize != null) [
    "--max-nar-size"
    cfg.maxNarSize
  ]
  ++ lib.concatMap (key: [
    "--upstream-cache-key-name"
    key
  ]) cfg.upstreamCacheKeyNames
  ++ [
    "--cache-priority"
    (toString cfg.priority)
    "--abort-incomplete-uploads-days"
    (toString cfg.abortIncompleteUploadsDays)
  ]
  ++ lib.concatMap (f: [
    "--sign-key-path"
    (toString f)
  ]) cfg.signKeyFiles
  ++ lib.optionals (cfg.signProgram != null) [
    "--sign-program"
    (lib.getExe cfg.signProgram)
  ]
  ++ lib.optionals (cfg.signPublicKey != null) [
    "--sign-public-key"
    cfg.signPublicKey
  ];
in
{
  options.services.niks3 = {
    enable = lib.mkEnableOption "niks3 server";

    package = lib.mkOption {
      type = lib.types.package;
      default = pkgs.callPackage ../packages/niks3.nix { };
      defaultText = lib.literalExpression "pkgs.callPackage ./niks3.nix { }";
      description = "The niks3 CLI package (push, gc).";
    };

    serverPackage = lib.mkOption {
      type = lib.types.package;
      default = pkgs.callPackage ../packages/niks3-server.nix { };
      defaultText = lib.literalExpression "pkgs.callPackage ./niks3-server.nix { }";
      description = "The niks3-server package.";
    };

    extraArgs = lib.mkOption {
      type = lib.types.str;
      default = "";
      description = ''
        Additional raw command-line arguments supplied to niks3-server.
        Escape sequences like %h are interpreted by systemd.
      '';
    };

    httpAddr = lib.mkOption {
      type = lib.types.str;
      default = "127.0.0.1:5751";
      description = "HTTP address to listen on.";
    };

    database = {
      connectionString = lib.mkOption {
        type = lib.types.str;
        default = "postgres:///niks3?user=niks3";
        defaultText = lib.literalExpression ''"postgres:///niks3?user=niks3"'';
        example = "postgres://niks3:password@localhost/niks3?sslmode=disable";
        description = ''
          Postgres connection string.
          When createLocally is true, the default uses Unix socket authentication.
          See https://pkg.go.dev/github.com/lib/pq#hdr-Connection_String_Parameters
        '';
      };

      createLocally = lib.mkOption {
        type = lib.types.bool;
        default = true;
        description = ''
          Whether to create the database locally.
          This will create a PostgreSQL database named 'niks3' with a user 'niks3'.
        '';
      };
    };

    s3 = {
      endpoint = lib.mkOption {
        type = lib.types.str;
        example = "s3.amazonaws.com";
        description = "S3 endpoint URL.";
      };

      bucket = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        example = "niks3-bucket";
        description = "S3 bucket name. If null, $NIKS3_S3_BUCKET is used.";
      };

      prefix = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        example = "caches/nix";
        description = "S3 prefix within the bucket. If unset, $NIKS3_S3_PREFIX is used.";
      };

      region = lib.mkOption {
        type = lib.types.str;
        default = "";
        description = ''
          S3 region override. When set, this region is used for request signing
          instead of auto-detecting from the endpoint URL.
          Required for some S3-compatible providers (e.g., "auto" for Cloudflare R2,
          "eu-central-003" for Backblaze B2).
          If empty, the region is inferred from the endpoint URL, defaulting to "us-east-1".
        '';
        example = "us-east-1";
      };

      useSSL = lib.mkOption {
        type = lib.types.bool;
        default = true;
        description = "Whether to use SSL for S3 connections.";
      };

      publicUrl = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        example = "https://s3.example.com";
        description = ''
          Externally reachable S3 base URL (http(s)://host[:port]) used in
          presigned URLs handed to clients. Defaults to the endpoint. Set this
          when the server reaches S3 via an internal address that clients
          cannot resolve.
        '';
      };

      bucketLookup = lib.mkOption {
        type = lib.types.enum [
          "auto"
          "dns"
          "path"
        ];
        default = "auto";
        description = ''
          S3 bucket addressing style. "auto" lets the client pick (virtual-host
          for AWS/GCS/Aliyun, path-style otherwise). Set "dns" to force
          virtual-host style (<bucket>.<endpoint>), required by providers that
          reject path-style requests (e.g. CoreWeave). Set "path" to force
          path-style.
        '';
        example = "dns";
      };

      accessKeyFile = lib.mkOption {
        type = lib.types.nullOr lib.types.path;
        default = null;
        description = ''
          Path to file containing S3 access key.
          The file should contain only the access key without any newlines.
        '';
      };

      secretKeyFile = lib.mkOption {
        type = lib.types.nullOr lib.types.path;
        default = null;
        description = ''
          Path to file containing S3 secret key.
          The file should contain only the secret key without any newlines.
        '';
      };

      useIAM = lib.mkOption {
        type = lib.types.bool;
        default = false;
        description = ''
          Use IAM credentials from the environment (IRSA, EC2 instance profile, etc.)
          instead of static access key / secret key files.
          When enabled, accessKeyFile and secretKeyFile are not required.
        '';
      };
    };

    apiTokenFile = lib.mkOption {
      type = lib.types.path;
      description = ''
        Path to file containing the API token for authentication.
        The token must be at least 36 characters long.
        The file should contain only the token without any newlines.
        Required for server authentication and GC operations.
      '';
    };

    oidc = {
      providers = lib.mkOption {
        type = lib.types.attrsOf providerModule;
        default = { };
        description = ''
          OIDC providers for authentication. Enables OIDC authentication for CI/CD systems
          like GitHub Actions and GitLab CI. Optional, used alongside apiTokenFile.
        '';
        example = lib.literalExpression ''
          {
            github = {
              issuer = "https://token.actions.githubusercontent.com";
              audience = "https://cache.example.com";
              boundClaims = {
                repository_owner = [ "myorg" ];
              };
            };
          }
        '';
      };

      allowInsecure = lib.mkOption {
        type = lib.types.bool;
        default = false;
        description = ''
          Allow HTTP issuers instead of requiring HTTPS.
          WARNING: This should ONLY be used for testing purposes.
        '';
      };
    };

    signKeyFiles = lib.mkOption {
      type = lib.types.listOf lib.types.path;
      default = [ ];
      description = ''
        List of paths to signing key files for signing narinfo files.
        Each file should contain an Ed25519 key in the format "name:base64-key".
        Multiple keys can be provided for key rotation.
      '';
      example = lib.literalExpression "[ /run/secrets/niks3-sign-key ]";
    };

    signProgram = lib.mkOption {
      type = lib.types.nullOr lib.types.package;
      default = null;
      description = ''
        Package providing a long-running executable that signs narinfo batches
        (newline-delimited JSON over stdin/stdout, restarted on failure).
        Runs without arguments, with the server's environment and permissions.
        Must be set together with signPublicKey.
      '';
    };

    signPublicKey = lib.mkOption {
      type = lib.types.nullOr lib.types.str;
      default = null;
      description = ''
        Ed25519 public key of the signing program in "name:base64-public-key" format.
        Must be set together with signProgram.
      '';
    };

    cacheUrl = lib.mkOption {
      type = lib.types.nullOr lib.types.str;
      default = null;
      example = "https://cache.example.com";
      description = ''
        Public URL where the binary cache is accessible.
        This is used to generate a landing page (index.html) with usage instructions
        and public keys, which is uploaded to the S3 bucket.
        Also used for redirecting requests to the niks3 server root to the public cache.
      '';
    };

    serverUrl = lib.mkOption {
      type = lib.types.nullOr lib.types.str;
      default = null;
      example = "https://niks3.example.com";
      description = ''
        Public URL of the niks3 server itself (distinct from cacheUrl when reads
        are served straight from S3/CDN). The generated landing page fetches
        cache stats from {serverUrl}/api/cache-stats. If unset, the page uses a
        same-origin relative path, which only works when the cache is served by
        niks3 or a proxy that routes /api/cache-stats to it.
      '';
    };

    maxNarSize = lib.mkOption {
      type = lib.types.nullOr lib.types.str;
      default = null;
      example = "2G";
      description = ''
        Maximum uncompressed NAR size accepted for upload (e.g. "2G", "512M").
        Clients skip closures containing larger store paths. Null means unlimited.
      '';
    };

    upstreamCacheKeyNames = lib.mkOption {
      type = lib.types.listOf lib.types.str;
      default = [ ];
      example = [ "cache.nixos.org-1" ];
      description = ''
        Signing key names of upstream caches. When non-empty, clients skip
        non-root closure paths whose signatures include one of these keys;
        top-level paths are always uploaded. Empty disables filtering.

        Skipped paths are assumed to remain available from the upstream cache.
        If an upstream path is garbage collected later, substitution of a
        closure that references it can fail or fall back to a build from source.
      '';
    };

    priority = lib.mkOption {
      type = lib.types.int;
      default = 30;
      description = ''
        Priority advertised in nix-cache-info. Lower is preferred by Nix;
        cache.nixos.org uses 40.
      '';
    };

    abortIncompleteUploadsDays = lib.mkOption {
      type = lib.types.ints.unsigned;
      default = 2;
      description = ''
        Install a bucket lifecycle rule that aborts multipart uploads under
        nar/ after this many days, as a backstop for niks3's own cleanup.
        Needs s3:GetLifecycleConfiguration and s3:PutLifecycleConfiguration;
        without them niks3 logs a warning on startup. 0 disables the rule
        and the warning.
      '';
    };

    user = lib.mkOption {
      type = lib.types.str;
      default = "niks3";
      description = "User under which the niks3 server runs.";
    };

    group = lib.mkOption {
      type = lib.types.str;
      default = "niks3";
      description = "Group under which the niks3 server runs.";
    };

    readProxy = {
      enable = lib.mkEnableOption "built-in read proxy for serving the cache from a private S3 bucket";

      redirectTTL = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        example = "15m";
        description = ''
          Redirect NAR reads to presigned S3 URLs valid for this long instead
          of streaming them through niks3. Anyone holding such a URL can fetch
          the object until it expires.
        '';
      };

      pinReadGrace = lib.mkOption {
        type = lib.types.str;
        default = "1h";
        example = "30m";
        description = ''
          How long the previous target of a pin stays readable after the pin
          moves. A download in progress finishes and a rollback still works.
          If the pin moves again, only the latest previous target is readable.
        '';
      };
    };

    nginx = {
      enable = lib.mkEnableOption "nginx reverse proxy for niks3";

      domain = lib.mkOption {
        type = lib.types.str;
        example = "cache.example.com";
        description = "Domain name for the nginx virtual host.";
      };

      proxyTimeout = lib.mkOption {
        type = lib.types.str;
        default = "300s";
        example = "600s";
        description = ''
          Timeout for proxy connections. This sets proxy_connect_timeout,
          proxy_send_timeout, and proxy_read_timeout.
        '';
      };

      clientMaxBodySize = lib.mkOption {
        type = lib.types.str;
        default = "128m";
        description = ''
          Sets client_max_body_size. Push requests list every object in the
          closure, so large closures exceed nginx's 10m default. Matches the
          server's own limit.
        '';
      };

      enableACME = lib.mkOption {
        type = lib.types.bool;
        default = true;
        description = "Whether to enable ACME (Let's Encrypt) for the domain.";
      };

      forceSSL = lib.mkOption {
        type = lib.types.bool;
        default = true;
        description = "Whether to force SSL for the domain.";
      };

      mtls = {
        enable = lib.mkEnableOption "mTLS client certificate authentication";

        clientCAFile = lib.mkOption {
          type = lib.types.path;
          example = "/etc/niks3/client-ca.pem";
          description = ''
            CA bundle nginx uses to verify client certificates.
            Requests presenting a valid cert are accepted by niks3 without
            a bearer token.
          '';
        };

        require = lib.mkOption {
          type = lib.types.bool;
          default = false;
          description = ''
            Require a client certificate (`ssl_verify_client on`). The
            default `optional` lets clients fall back to bearer-token auth.
          '';
        };

        boundSubjects = lib.mkOption {
          type = lib.types.listOf lib.types.str;
          default = [ ];
          example = [ "CN=ci-runner,*" ];
          description = ''
            Restrict mTLS write auth to certs whose subject DN matches one
            of these glob patterns (`*` and `?` supported). Empty = any
            verified cert.
          '';
        };

        boundSubjectsRead = lib.mkOption {
          type = lib.types.listOf lib.types.str;
          default = [ ];
          example = [ "CN=*,O=Acme" ];
          description = ''
            Gate the built-in read proxy behind mTLS: only certs whose
            subject DN matches one of these globs may read. Empty = the
            read proxy is public (default). Implies `require = true` so
            nginx demands a cert on every connection.
          '';
        };

        readPins = lib.mkOption {
          type = lib.types.listOf lib.types.str;
          default = [ ];
          example = [ "CN=*=host-{cn}" ];
          description = ''
            Certificates that may read only what a pin reaches, as
            `<subject-glob>=<pin-glob>`. `{cn}` in the pin glob stands for the
            certificate's common name: `CN=*=host-{cn}` lets `CN=web-01` read
            the pin `host-web-01`.

            A certificate that matches `boundSubjects` or `boundSubjectsRead`
            keeps its full access. Any other request that carries a token
            is judged by the token.

            Needs `boundSubjects`.
          '';
        };
      };
    };

    gc = {
      enable = lib.mkOption {
        type = lib.types.bool;
        default = true;
        description = ''
          Whether to enable automatic garbage collection.
          When enabled, a systemd timer will periodically clean up old closures and orphan objects.
        '';
      };

      olderThan = lib.mkOption {
        type = lib.types.str;
        default = "720h"; # 30 days
        example = "168h"; # 7 days
        description = ''
          Duration string for how old closures must be before being garbage collected.
          Accepts Go duration format (e.g., "720h" for 30 days, "168h" for 7 days).
        '';
      };

      failedUploadsOlderThan = lib.mkOption {
        type = lib.types.str;
        default = "6h";
        example = "12h";
        description = ''
          Duration string for how old failed uploads must be before being cleaned up.
          Accepts Go duration format (e.g., "6h" for 6 hours, "12h" for 12 hours).
          Failed uploads are incomplete or stale upload attempts.
        '';
      };

      schedule = lib.mkOption {
        type = lib.types.str;
        default = "daily";
        example = "*-*-* 02:00:00";
        description = ''
          When to run garbage collection. Uses systemd timer calendar format.
          Default is "daily" (runs once per day at midnight).
          See systemd.time(7) for more details.
        '';
      };

      randomizedDelaySec = lib.mkOption {
        type = lib.types.int;
        default = 1800; # 30 minutes
        description = ''
          Add a randomized delay (in seconds) before starting garbage collection.
          This helps distribute load when multiple instances are running.
        '';
      };
    };
  };

  config = lib.mkIf cfg.enable {
    assertions = [
      {
        assertion = (cfg.signProgram != null) == (cfg.signPublicKey != null);
        message = "services.niks3.signProgram and services.niks3.signPublicKey must be set together";
      }
      {
        assertion = cfg.s3.useIAM || cfg.s3.accessKeyFile != null;
        message = "services.niks3.s3.accessKeyFile must be set (or enable s3.useIAM)";
      }
      {
        assertion = cfg.s3.useIAM || cfg.s3.secretKeyFile != null;
        message = "services.niks3.s3.secretKeyFile must be set (or enable s3.useIAM)";
      }
      {
        assertion = !(cfg.s3.useIAM && (cfg.s3.accessKeyFile != null || cfg.s3.secretKeyFile != null));
        message = "s3.useIAM cannot be combined with s3.accessKeyFile / s3.secretKeyFile";
      }
      {
        assertion = cfg.nginx.mtls.readPins == [ ] || cfg.nginx.mtls.boundSubjects != [ ];
        message = "services.niks3.nginx.mtls.readPins requires services.niks3.nginx.mtls.boundSubjects to be set";
      }
    ];

    users.users = lib.mkIf (cfg.user == "niks3") {
      niks3 = {
        group = cfg.group;
        isSystemUser = true;
      };
    };

    users.groups = lib.mkIf (cfg.group == "niks3") {
      niks3 = { };
    };

    services.postgresql = lib.mkIf cfg.database.createLocally {
      enable = true;
      ensureDatabases = [ "niks3" ];
      ensureUsers = [
        {
          name = "niks3";
          ensureDBOwnership = true;
        }
      ];
      # Allow local Unix socket connections
      authentication = ''
        local all niks3 peer
      '';
    };

    # Socket activation lets systemd own the listening socket: it stays open
    # across server restarts, so connections during a redeploy queue in the
    # backlog instead of being refused. niks3-server picks it up via LISTEN_FDS.
    systemd.sockets.niks3 = {
      description = "niks3 server socket";
      wantedBy = [ "sockets.target" ];
      socketConfig.ListenStream = cfg.httpAddr;
    };

    # Only nginx can reach this socket, so the mTLS headers are trusted here
    # and stripped on httpAddr.
    systemd.sockets.niks3-proxy = lib.mkIf cfg.nginx.mtls.enable {
      description = "niks3 server proxy socket";
      wantedBy = [ "sockets.target" ];
      socketConfig = {
        ListenStream = proxySocket;
        FileDescriptorName = "proxy";
        Service = "niks3.service";
        SocketUser = config.services.nginx.user;
        SocketGroup = cfg.group;
        SocketMode = "0600";
        DirectoryMode = "0755";
      };
    };

    systemd.services.niks3 = {
      description = "niks3 server";
      # Start eagerly at boot (so bucket init and landing-page upload happen
      # without waiting for the first request), but bind via the socket unit.
      wantedBy = [ "multi-user.target" ];
      after = [
        "network.target"
        "niks3.socket"
      ]
      ++ lib.optional cfg.nginx.mtls.enable "niks3-proxy.socket"
      ++ lib.optional cfg.database.createLocally "postgresql.target";
      requires = [
        "niks3.socket"
      ]
      ++ lib.optional cfg.nginx.mtls.enable "niks3-proxy.socket"
      ++ lib.optional cfg.database.createLocally "postgresql.service";

      # The default stops niks3.socket along with the service on a switch, so
      # clients get refused until the new generation starts it again.
      stopIfChanged = false;

      serviceConfig = {
        # niks3-server sends sd_notify READY=1 once the listener is bound and
        # WATCHDOG=1 heartbeats (gated on a DB ping) while WatchdogSec is set.
        Type = "notify";
        NotifyAccess = "main";
        WatchdogSec = "30s";
        ExecStart =
          "${lib.getExe' cfg.serverPackage "niks3-server"} ${utils.escapeSystemdExecArgs serverArgs}"
          + lib.optionalString (cfg.extraArgs != "") " ${cfg.extraArgs}";
        User = cfg.user;
        Group = cfg.group;
        Restart = "always";
        RestartSec = "10s";

        # Hardening
        NoNewPrivileges = true;
        PrivateTmp = true;
        PrivateDevices = true;
        ProtectSystem = "strict";
        ProtectHome = true;
        ProtectControlGroups = true;
        ProtectKernelModules = true;
        ProtectKernelTunables = true;
        RestrictAddressFamilies = [
          "AF_UNIX"
          "AF_INET"
          "AF_INET6"
        ];
        RestrictNamespaces = true;
        RestrictRealtime = true;
        RestrictSUIDSGID = true;
        RemoveIPC = true;
        LockPersonality = true;
        SystemCallFilter = [
          "@system-service"
          "~@privileged"
        ];
        SystemCallArchitectures = "native";

        # State directory
        StateDirectory = "niks3";
        StateDirectoryMode = "0700";
      };
    };

    systemd.services.niks3-gc = lib.mkIf cfg.gc.enable {
      description = "niks3 garbage collection";
      after = [
        "network.target"
        "niks3.service"
      ];
      requires = [ "niks3.service" ];

      serviceConfig = {
        Type = "oneshot";
        ExecStart = ''
          ${lib.getExe' cfg.package "niks3"} gc \
            --server-url "http://${cfg.httpAddr}" \
            --auth-token-path "${cfg.apiTokenFile}" \
            --older-than "${cfg.gc.olderThan}" \
            --failed-uploads-older-than "${cfg.gc.failedUploadsOlderThan}"
        '';
        User = cfg.user;
        Group = cfg.group;

        # Hardening
        NoNewPrivileges = true;
        PrivateTmp = true;
        PrivateDevices = true;
        ProtectSystem = "strict";
        ProtectHome = true;
        ProtectControlGroups = true;
        ProtectKernelModules = true;
        ProtectKernelTunables = true;
        RestrictAddressFamilies = [
          "AF_UNIX"
          "AF_INET"
          "AF_INET6"
        ];
        RestrictNamespaces = true;
        RestrictRealtime = true;
        RestrictSUIDSGID = true;
        RemoveIPC = true;
        LockPersonality = true;
        SystemCallFilter = [
          "@system-service"
          "~@privileged"
        ];
        SystemCallArchitectures = "native";
      };
    };

    systemd.timers.niks3-gc = lib.mkIf cfg.gc.enable {
      description = "niks3 garbage collection timer";
      wantedBy = [ "timers.target" ];

      timerConfig = {
        OnCalendar = cfg.gc.schedule;
        RandomizedDelaySec = cfg.gc.randomizedDelaySec;
        Persistent = true;
      };
    };

    services.nginx = lib.mkIf cfg.nginx.enable {
      enable = true;
      virtualHosts.${cfg.nginx.domain} = {
        forceSSL = cfg.nginx.forceSSL;
        enableACME = cfg.nginx.enableACME;
        extraConfig = lib.optionalString cfg.nginx.mtls.enable ''
          ssl_client_certificate ${cfg.nginx.mtls.clientCAFile};
          ssl_verify_client ${
            if cfg.nginx.mtls.require || cfg.nginx.mtls.boundSubjectsRead != [ ] then "on" else "optional"
          };
        '';
        locations."/" = {
          proxyPass =
            if cfg.nginx.mtls.enable then "http://unix:${proxySocket}" else "http://${cfg.httpAddr}";
          extraConfig = ''
            proxy_connect_timeout ${cfg.nginx.proxyTimeout};
            proxy_send_timeout ${cfg.nginx.proxyTimeout};
            proxy_read_timeout ${cfg.nginx.proxyTimeout};
            client_max_body_size ${cfg.nginx.clientMaxBodySize};
          ''
          + lib.optionalString cfg.nginx.mtls.enable ''
            # niks3 trusts these headers iff --mtls-proxy-header is set.
            # Always set them (overriding any inbound value) so a client
            # can't smuggle a fake SUCCESS through a misconfigured proxy.
            proxy_set_header X-SSL-Client-Verify $ssl_client_verify;
            proxy_set_header X-SSL-Client-Dn $ssl_client_s_dn;
          '';
        };
      };
    };
  };
}
