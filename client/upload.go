package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"
)

// getNARKey generates the NAR object key based on content hash (NarHash) for deduplication.
func getNARKey(narHash string) (string, error) {
	// Convert NarHash to Nix32 format and strip "sha256:" prefix for filename
	narHashNix32, err := ConvertHashToNix32(narHash)
	if err != nil {
		return "", fmt.Errorf("converting nar hash: %w", err)
	}

	narHashPart := strings.TrimPrefix(narHashNix32, "sha256:")
	narFilename := narHashPart + ".nar.zst"

	return "nar/" + narFilename, nil
}

// resolveSymlinks resolves any symlinks in the given paths to their actual store paths.
// Resolves symlinks iteratively until reaching a path in the Nix store, then stops.
// This prevents resolving symlinks within the store to subdirectory paths which would break hash extraction.
func resolveSymlinks(paths []string, storeDir string) ([]string, error) {
	resolved := make([]string, 0, len(paths))
	storeDirPrefix := storeDir + "/"

	const maxSymlinkDepth = 255 // Same limit as Go's filepath.EvalSymlinks (allows 255 resolutions, errors on 256th)

	for _, path := range paths {
		currentPath := path

		// Resolve symlinks iteratively until we reach a path in the store
		for i := range maxSymlinkDepth {
			// If we've reached a path in the store, stop resolving
			if strings.HasPrefix(currentPath, storeDirPrefix) {
				break
			}

			// Check if the current path is a symlink
			linkTarget, err := os.Readlink(currentPath)
			if err != nil {
				// Not a symlink or doesn't exist
				if os.IsNotExist(err) {
					return nil, fmt.Errorf("path does not exist: %s: %w", currentPath, err)
				}
				// Not a symlink, use as-is
				break
			}

			// Make the link target absolute if it's relative
			if !filepath.IsAbs(linkTarget) {
				linkTarget = filepath.Join(filepath.Dir(currentPath), linkTarget)
			}

			if i+1 > maxSymlinkDepth {
				return nil, fmt.Errorf("too many symlinks resolving path: %s", path)
			}

			currentPath = linkTarget
		}

		resolved = append(resolved, currentPath)
	}

	return resolved, nil
}

// ResolveStorePath resolves symlinks (e.g. a nix-build ./result link) until
// the path points into the Nix store. Needed wherever a raw user-supplied
// path is sent to the server, which only accepts store paths.
func (c *Client) ResolveStorePath(path string) (string, error) {
	resolved, err := resolveSymlinks([]string{path}, c.storeDir)
	if err != nil {
		return "", err
	}

	return resolved[0], nil
}

// ClosureInfo represents a closure with its associated objects.
type ClosureInfo struct {
	NarinfoKey string
	Objects    []ObjectWithRefs
}

// PrepareClosuresResult contains the result of preparing closures.
type PrepareClosuresResult struct {
	Closures          []ClosureInfo
	PathInfoByHash    map[string]*PathInfo
	NARKeyToHash      map[string]string           // Maps NAR object key -> store path hash
	LogPathsByKey     map[string]string           // Maps log object key -> local log file path
	RealisationsByKey map[string]*RealisationInfo // Maps realisation key -> realisation info
}

// PrepareClosures prepares closures from path info, including NAR, .ls, narinfo, build log, and realisation objects.
// Build logs are automatically discovered for output paths and included by default.
// Each realisation (see QueryRealisations) goes with the path it realises.
// topLevelPaths specifies which paths are closure roots - one ClosureInfo is created per top-level path.
func PrepareClosures(topLevelPaths []string, pathInfos map[string]*PathInfo, realisations map[string]*RealisationInfo) (*PrepareClosuresResult, error) {
	return prepareClosures(topLevelPaths, pathInfos, realisations, nil)
}

func prepareClosures(topLevelPaths []string, pathInfos map[string]*PathInfo, realisations map[string]*RealisationInfo, excludedPaths map[string]struct{}) (*PrepareClosuresResult, error) {
	pathInfoByHash := make(map[string]*PathInfo)
	narKeyToHash := make(map[string]string)
	logPathsByKey := make(map[string]string)

	// First pass: collect all objects for all paths
	allObjects := make(map[string][]ObjectWithRefs) // storePath -> objects for that path

	for storePath, pathInfo := range pathInfos {
		if _, excluded := excludedPaths[storePath]; excluded {
			continue
		}

		hash, err := GetStorePathHash(storePath)
		if err != nil {
			return nil, fmt.Errorf("getting store path hash: %w", err)
		}

		pathInfoByHash[hash] = pathInfo

		references, err := objectReferences(pathInfo.References, pathInfos, excludedPaths)
		if err != nil {
			return nil, err
		}

		// NAR file object - use NarHash for content-based deduplication
		narKey, err := getNARKey(pathInfo.NarHash.String())
		if err != nil {
			return nil, fmt.Errorf("getting NAR key: %w", err)
		}

		// Map NAR key back to store path hash for later lookup
		narKeyToHash[narKey] = hash

		// Everything that lives and dies with the narinfo.
		parts := []ObjectWithRefs{
			{
				Key:     narKey,
				Type:    ObjectTypeNAR,
				Refs:    []string{},
				NarSize: &pathInfo.NarSize, // Include NarSize for multipart estimation
			},
			{
				Key:  hash + ".ls",
				Type: ObjectTypeListing,
				Refs: []string{},
			},
		}

		if pathInfo.Deriver != nil && *pathInfo.Deriver != "" {
			drvPath := *pathInfo.Deriver

			logPath, err := GetBuildLogPath(drvPath)
			if err != nil {
				slog.Warn("Error checking for build log", "drv_path", drvPath, "store_path", storePath, "error", err)
			} else if logPath != "" {
				logKey := "log/" + filepath.Base(drvPath)
				parts = append(parts, ObjectWithRefs{Key: logKey, Type: ObjectTypeBuildLog, Refs: []string{}})
				logPathsByKey[logKey] = logPath

				slog.Debug("Found build log for path", "store_path", storePath, "drv_path", drvPath, "log_key", logKey)
			}
		}

		for realisationKey, realisation := range realisations {
			if realisation.OutPath == filepath.Base(storePath) {
				parts = append(parts, ObjectWithRefs{Key: realisationKey, Type: ObjectTypeRealisation, Refs: []string{}})
			}
		}

		// GC keeps what the narinfo references, so it references all its parts.
		narinfoRefs := references
		for _, o := range parts {
			narinfoRefs = append(narinfoRefs, o.Key)
		}

		objects := append([]ObjectWithRefs{{Key: hash + ".narinfo", Type: ObjectTypeNarinfo, Refs: narinfoRefs}}, parts...)

		allObjects[storePath] = objects
	}

	// Second pass: compute closure membership for each top-level path
	closureMembership := computeClosureMembership(topLevelPaths, pathInfos)

	// Third pass: create one ClosureInfo per top-level path with only its reachable objects
	closures := make([]ClosureInfo, 0, len(topLevelPaths))

	for _, topLevelPath := range topLevelPaths {
		// Get the narinfo key for this top-level path
		topLevelHash, err := GetStorePathHash(topLevelPath)
		if err != nil {
			return nil, fmt.Errorf("getting top-level path hash: %w", err)
		}

		narinfoKey := topLevelHash + ".narinfo"

		// Collect objects only for paths reachable from this top-level path
		var closureObjects []ObjectWithRefs

		reachable := closureMembership[topLevelPath]

		for storePath, objects := range allObjects {
			if reachable[storePath] {
				closureObjects = append(closureObjects, objects...)
			}
		}

		closures = append(closures, ClosureInfo{
			NarinfoKey: narinfoKey,
			Objects:    closureObjects,
		})
	}

	return &PrepareClosuresResult{
		Closures:          closures,
		PathInfoByHash:    pathInfoByHash,
		NARKeyToHash:      narKeyToHash,
		LogPathsByKey:     logPathsByKey,
		RealisationsByKey: realisations,
	}, nil
}

// objectReferences resolves a path's references into server object keys for GC.
// Upstream-filtered references are contracted through so descendants that are
// still uploaded remain reachable without requiring the filtered path itself.
func objectReferences(refs []string, pathInfos map[string]*PathInfo, excludedPaths map[string]struct{}) ([]string, error) {
	references := make([]string, 0, len(refs))
	seen := make(map[string]struct{}, len(refs))

	var visit func(string) error

	visit = func(storePath string) error {
		if _, ok := seen[storePath]; ok {
			return nil
		}

		seen[storePath] = struct{}{}

		if _, excluded := excludedPaths[storePath]; excluded {
			info, ok := pathInfos[storePath]
			if !ok {
				return nil
			}

			for _, ref := range info.References {
				if err := visit(ref); err != nil {
					return err
				}
			}

			return nil
		}

		refHash, err := GetStorePathHash(storePath)
		if err != nil {
			return fmt.Errorf("getting reference hash: %w", err)
		}

		references = append(references, refHash+".narinfo")

		return nil
	}

	for _, ref := range refs {
		if err := visit(ref); err != nil {
			return nil, err
		}
	}

	return references, nil
}

// computeClosureMembership returns, for each top-level path, the set of store
// paths reachable from it via references.
func computeClosureMembership(topLevelPaths []string, pathInfos map[string]*PathInfo) map[string]map[string]bool {
	closureMembership := make(map[string]map[string]bool) // topLevelPath -> set of reachable paths

	for _, topLevelPath := range topLevelPaths {
		reachable := make(map[string]bool)

		var visit func(string)

		visit = func(path string) {
			if reachable[path] {
				return
			}

			reachable[path] = true

			pathInfo, ok := pathInfos[path]
			if !ok {
				return
			}

			for _, ref := range pathInfo.References {
				visit(ref)
			}
		}
		visit(topLevelPath)
		closureMembership[topLevelPath] = reachable
	}

	return closureMembership
}

// upstreamCacheFilterStats counts store paths dropped because they are signed
// by an upstream cache.
type upstreamCacheFilterStats struct {
	Paths    int
	NarBytes uint64
}

// findUpstreamCachedPaths finds non-root closure paths whose signatures include
// a configured upstream cache key name. Top-level paths are always kept. A path
// signed by an upstream cache is assumed to be available there. The returned
// set is omitted from uploads without removing paths from pathInfos, so closure
// traversal and size checks still see the full graph.
func findUpstreamCachedPaths(topLevelPaths []string, pathInfos map[string]*PathInfo, upstreamCacheKeyNames []string) (map[string]struct{}, upstreamCacheFilterStats) {
	skipped := make(map[string]struct{})
	if len(upstreamCacheKeyNames) == 0 || len(pathInfos) == 0 {
		return skipped, upstreamCacheFilterStats{}
	}

	upstreamKeys := make(map[string]struct{}, len(upstreamCacheKeyNames))
	for _, key := range upstreamCacheKeyNames {
		upstreamKeys[key] = struct{}{}
	}

	roots := make(map[string]struct{}, len(topLevelPaths))
	for _, path := range topLevelPaths {
		roots[path] = struct{}{}
	}

	var stats upstreamCacheFilterStats

	for path, info := range pathInfos {
		if _, isRoot := roots[path]; !isRoot && isSignedByUpstreamCache(info.Signatures, upstreamKeys) {
			stats.Paths++
			stats.NarBytes += info.NarSize
			skipped[path] = struct{}{}
		}
	}

	return skipped, stats
}

func isSignedByUpstreamCache(signatures []string, upstreamKeys map[string]struct{}) bool {
	for _, sig := range signatures {
		name, _, ok := strings.Cut(sig, ":")
		if !ok {
			continue
		}

		if _, matched := upstreamKeys[name]; matched {
			return true
		}
	}

	return false
}

// skippedUploads counts store paths (and their uncompressed NAR bytes)
// dropped by filterOversizedClosures.
type skippedUploads struct {
	Paths    uint64
	NarBytes uint64
	Reasons  map[string]string // by top-level path
}

// filterOversizedClosures drops top-level paths whose closure contains a path
// with NarSize larger than maxNarSize. A limit of 0 disables filtering. It returns the kept
// top-level paths, pathInfos pruned to paths still reachable from them, and
// counts of what was skipped. Skipping only warns, never errors, so pushes
// and the build hook keep succeeding under a server-side size policy.
func filterOversizedClosures(topLevelPaths []string, pathInfos map[string]*PathInfo, maxNarSize uint64) ([]string, map[string]*PathInfo, skippedUploads) {
	return filterOversizedClosuresExcluding(topLevelPaths, pathInfos, maxNarSize, nil)
}

func filterOversizedClosuresExcluding(topLevelPaths []string, pathInfos map[string]*PathInfo, maxNarSize uint64, excludedPaths map[string]struct{}) ([]string, map[string]*PathInfo, skippedUploads) {
	if maxNarSize == 0 {
		return topLevelPaths, pathInfos, skippedUploads{}
	}

	closureMembership := computeClosureMembership(topLevelPaths, pathInfos)
	kept := make([]string, 0, len(topLevelPaths))
	reasons := map[string]string{}

nextClosure:
	for _, topLevelPath := range topLevelPaths {
		for path := range closureMembership[topLevelPath] {
			if _, excluded := excludedPaths[path]; excluded {
				continue
			}

			if info, ok := pathInfos[path]; ok && info.NarSize > maxNarSize {
				slog.Warn("Skipping closure: path exceeds server max NAR size",
					"top_level_path", topLevelPath,
					"oversized_path", path,
					"nar_size", info.NarSize,
					"max_nar_size", maxNarSize)

				reasons[topLevelPath] = fmt.Sprintf("%s: %d bytes exceed the server limit of %d", path, info.NarSize, maxNarSize)

				continue nextClosure
			}
		}

		kept = append(kept, topLevelPath)
	}

	if len(kept) == len(topLevelPaths) {
		return topLevelPaths, pathInfos, skippedUploads{}
	}

	// Prune pathInfos to paths still reachable from the kept top-level paths.
	prunedInfos := make(map[string]*PathInfo)

	for _, topLevelPath := range kept {
		for path := range closureMembership[topLevelPath] {
			if info, ok := pathInfos[path]; ok {
				prunedInfos[path] = info
			}
		}
	}

	skipped := skippedUploads{Reasons: reasons}

	for path, info := range pathInfos {
		if _, excluded := excludedPaths[path]; excluded {
			continue
		}

		if _, ok := prunedInfos[path]; !ok {
			skipped.Paths++
			skipped.NarBytes += info.NarSize
		}
	}

	return kept, prunedInfos, skipped
}

// createPending registers the closures with the server and returns the route
// to sign and complete them on, plus the pending objects keyed by pending ID.
// The server only signs narinfos that are pending for that specific ID, so
// callers must not merge these sets when signing.
//
// A server that announces pushes gets one push for all closures. Older
// servers, and ones that answer 404 or 405, get one pending closure each.
func (c *Client) createPending(ctx context.Context, closures []ClosureInfo) (string, map[string]map[string]PendingObject, error) {
	if cfg, err := c.GetCacheConfig(ctx); err == nil && cfg.Pushes {
		resp, err := c.CreatePush(ctx, closures, c.VerifyS3Integrity)
		if err == nil {
			return "pushes", map[string]map[string]PendingObject{resp.ID: ownedBy(resp.ID, resp.PendingObjects)}, nil
		}

		var statusErr *HTTPStatusError
		if !errors.As(err, &statusErr) || (statusErr.StatusCode != http.StatusNotFound && statusErr.StatusCode != http.StatusMethodNotAllowed) {
			return "", nil, fmt.Errorf("creating push: %w", err)
		}

		slog.Warn("Server has no /api/pushes, using pending closures", "error", err)
	}

	pendingByClosureID := make(map[string]map[string]PendingObject, len(closures))

	for _, closure := range closures {
		resp, err := c.CreatePendingClosure(ctx, closure.NarinfoKey, closure.Objects, c.VerifyS3Integrity)
		if err != nil {
			return "", nil, fmt.Errorf("creating pending closure: %w", err)
		}

		pendingByClosureID[resp.ID] = ownedBy(resp.ID, resp.PendingObjects)
	}

	return "pending_closures", pendingByClosureID, nil
}

// ownedBy notes on each object which push it is uploaded for.
func ownedBy(pushID string, objects map[string]PendingObject) map[string]PendingObject {
	for key, obj := range objects {
		obj.PushID = pushID
		objects[key] = obj
	}

	return objects
}

type narinfoTask struct {
	closureID string
	key       string
	meta      NarinfoMetadata
}

// PathReport tells what a push did with one of the paths it was given.
type PathReport struct {
	// Signatures is what the server signed the path with.
	Signatures []string
	// OtherBuild is the NAR hash the cache serves when another build of the
	// path was published first.
	OtherBuild string
	// Skipped tells why the size limit kept the path out of the cache.
	Skipped string
}

// SignAndUploadNarinfos signs narinfos and realisations on the server and
// uploads them to S3 in parallel. It reports on the store paths in reports.
// Each closure of realisationsByClosureID is in narinfosByClosureID too.
func (c *Client) SignAndUploadNarinfos(
	ctx context.Context,
	route string,
	narinfosByClosureID map[string]map[string]NarinfoMetadata,
	realisationsByClosureID map[string]map[string]*RealisationInfo,
	pendingObjects map[string]PendingObject,
	reports map[string]PathReport,
) error {
	var toUpload []narinfoTask

	// Closures can share a realisation; it is uploaded once.
	realisations := make(map[string]*RealisationInfo)
	realisationSignatures := make(map[string][]string)

	for closureID, narinfos := range narinfosByClosureID {
		metadata := make(map[string]RealisationMetadata, len(realisationsByClosureID[closureID]))
		for key, r := range realisationsByClosureID[closureID] {
			metadata[key] = r.metadata()
			realisations[key] = r
		}

		if len(narinfos) == 0 && len(metadata) == 0 {
			continue
		}

		signed, err := c.SignPendingClosure(ctx, route, closureID, narinfos, metadata)
		if err != nil {
			return fmt.Errorf("signing narinfos for closure %s: %w", closureID, err)
		}

		for key := range metadata {
			realisationSignatures[key] = signed.Signatures[key]
		}

		for key, own := range narinfos {
			meta := own
			meta.Signatures = signed.Signatures[key]
			narKey, published := signed.Published[key]

			if claimed, ok := signed.Claimed[key]; ok {
				meta, narKey = claimed, claimed.URL
			}

			other := narKey != "" && narKey != own.URL
			if other {
				slog.Info("Cache serves another build of the path", "path", own.StorePath, "nar", narKey)
			}

			if _, asked := reports[own.StorePath]; asked && other {
				hash := strings.TrimSuffix(strings.TrimPrefix(narKey, "nar/"), ".nar.zst")
				reports[own.StorePath] = PathReport{OtherBuild: "sha256:" + hash}
			} else if asked {
				reports[own.StorePath] = PathReport{Signatures: meta.Signatures}
			}

			if !published {
				toUpload = append(toUpload, narinfoTask{closureID: closureID, key: key, meta: meta})
			}
		}
	}

	g, gctx := errgroup.WithContext(ctx)

	for key, realisation := range realisations {
		g.Go(func() error {
			return c.uploadRealisation(gctx, uploadTask{key: key, obj: pendingObjects[key]}, realisation, realisationSignatures[key])
		})
	}

	g.Go(func() error {
		return c.uploadNarinfosInParallel(gctx, toUpload, pendingObjects)
	})

	return g.Wait() //nolint:wrapcheck // errgroup returns the first task's already-wrapped error
}

// uploadNarinfosInParallel generates, compresses, and uploads narinfos in parallel.
func (c *Client) uploadNarinfosInParallel(ctx context.Context, narinfos []narinfoTask, pendingObjects map[string]PendingObject) error {
	if len(narinfos) == 0 {
		return nil
	}

	slog.Info(fmt.Sprintf("Uploading %d narinfos", len(narinfos)))

	// Determine concurrency limit
	numWorkers := c.MaxConcurrentNARUploads
	if numWorkers <= 0 || numWorkers > len(narinfos) {
		numWorkers = len(narinfos)
	}

	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(numWorkers)

	for _, task := range narinfos {
		g.Go(func() error {
			content := generateNarinfoContent(&task.meta, task.meta.Signatures)

			// Compress narinfo
			compressed, err := CompressNarinfo(content)
			if err != nil {
				return fmt.Errorf("compressing narinfo %s: %w", task.key, err)
			}

			// Get presigned URL from pending objects
			pendingObj, ok := pendingObjects[task.key]
			if !ok || pendingObj.PresignedURL == "" {
				return fmt.Errorf("no presigned URL for narinfo %s", task.key)
			}

			// Upload to S3
			req, err := http.NewRequestWithContext(ctx, http.MethodPut, pendingObj.PresignedURL, bytes.NewReader(compressed))
			if err != nil {
				return fmt.Errorf("creating upload request for %s: %w", task.key, err)
			}

			req.Header.Set("Content-Type", "text/x-nix-narinfo")
			req.Header.Set("Content-Encoding", "zstd")

			resp, err := c.DoS3Request(ctx, req)
			if err != nil {
				return fmt.Errorf("uploading narinfo %s: %w", task.key, err)
			}

			deferCloseBody(resp)

			if resp.StatusCode < 200 || resp.StatusCode >= 300 {
				return fmt.Errorf("uploading narinfo %s: unexpected status %d", task.key, resp.StatusCode)
			}

			c.RegisterUploadedObject(ctx, pendingObj.PushID, task.key)
			slog.Debug("Uploaded narinfo", "key", task.key, "size", len(compressed))

			return nil
		})
	}

	return g.Wait() //nolint:wrapcheck // errgroup returns the first task's already-wrapped error
}

// PushPaths uploads store paths and their closures to the server.
// It returns the full list of store paths that were part of the uploaded
// closures (including transitive dependencies), which callers can use to
// prune queues of dependency paths that no longer need separate uploads.
func (c *Client) PushPaths(ctx context.Context, paths []string) ([]string, error) {
	closurePaths, _, err := c.pushPaths(ctx, paths)

	return closurePaths, err
}

// PushPathsReport pushes like PushPaths and reports on each of the paths.
func (c *Client) PushPathsReport(ctx context.Context, paths []string) (map[string]PathReport, error) {
	_, reports, err := c.pushPaths(ctx, paths)

	return reports, err
}

// pushPaths pushes again when the server refuses the commit because garbage
// collection marked an object the push was told is cached. The second push
// uploads that object.
func (c *Client) pushPaths(ctx context.Context, paths []string) ([]string, map[string]PathReport, error) {
	closurePaths, reports, err := c.pushPathsOnce(ctx, paths)

	var status *HTTPStatusError
	if errors.As(err, &status) && status.StatusCode == http.StatusConflict {
		slog.Warn("Pushing again", "error", err)

		return c.pushPathsOnce(ctx, paths)
	}

	return closurePaths, reports, err
}

func (c *Client) applyUploadFilters(ctx context.Context, resolvedPaths []string, pathInfos map[string]*PathInfo) ([]string, map[string]*PathInfo, map[string]struct{}, skippedUploads) {
	var (
		maxNarSize            uint64
		upstreamCacheKeyNames []string
	)

	if cfg, err := c.GetCacheConfig(ctx); err != nil {
		slog.Warn("Failed to fetch cache config, uploading without size or upstream cache filters", "error", err)
	} else {
		maxNarSize = cfg.MaxNarSize
		upstreamCacheKeyNames = cfg.UpstreamCacheKeyNames
	}

	upstreamFilteredPaths, upstreamFiltered := findUpstreamCachedPaths(resolvedPaths, pathInfos, upstreamCacheKeyNames)
	if upstreamFiltered.Paths > 0 {
		slog.Info("Skipped paths already signed by upstream caches",
			"paths", upstreamFiltered.Paths,
			"nar_bytes", upstreamFiltered.NarBytes)
	}

	var skipped skippedUploads

	resolvedPaths, pathInfos, skipped = filterOversizedClosuresExcluding(resolvedPaths, pathInfos, maxNarSize, upstreamFilteredPaths)
	c.ReportSkippedUploads(ctx, skipped.Paths, skipped.NarBytes)

	return resolvedPaths, pathInfos, upstreamFilteredPaths, skipped
}

func (c *Client) pushPathsOnce(ctx context.Context, args []string) ([]string, map[string]PathReport, error) {
	startTime := time.Now()

	paths, derivationOutputs := splitDerivationOutputs(args)
	paths = withFixedOutputs(paths, derivationOutputs)

	named, namedOutPaths, err := c.namedRealisations(ctx, derivationOutputs)
	if err != nil {
		return nil, nil, fmt.Errorf("querying realisations: %w", err)
	}

	// Resolve symlinks to actual store paths
	resolvedPaths, err := resolveSymlinks(paths, c.storeDir)
	if err != nil {
		return nil, nil, fmt.Errorf("resolving symlinks: %w", err)
	}

	slog.Debug("Resolved paths", "original", paths, "resolved", resolvedPaths)

	// Keyed by store path, and handed out under the path as it was given.
	given := resolvedPaths
	reports := make(map[string]PathReport, len(given))

	for _, p := range given {
		reports[p] = PathReport{}
	}

	report := func() map[string]PathReport {
		out := make(map[string]PathReport, len(paths))
		for i, p := range paths {
			out[p] = reports[given[i]]
		}

		return out
	}

	// Skip cached closures before the local closure walk, unless S3
	// verification asks to check what the database believes present.
	if c.VerifyS3Integrity {
		slog.Debug("Verifying S3 integrity, not skipping cached closures")
	} else if present, err := c.ClosuresExist(ctx, resolvedPaths); err != nil {
		slog.Debug("Cannot ask for pushed closures, pushing everything", "error", err)
	} else if len(present) > 0 {
		missing := slices.DeleteFunc(slices.Clone(resolvedPaths), func(p string) bool { return present[p] })

		if len(missing) == 0 && len(namedOutPaths) == 0 {
			slog.Info(fmt.Sprintf("All %d paths already cached", len(resolvedPaths)))

			return resolvedPaths, report(), nil
		}

		resolvedPaths = missing
	}

	// Push the outputs of named derivations even if cached: the server
	// uploads only what it lacks, such as a realisation of an output that
	// another derivation built first.
	for _, p := range namedOutPaths {
		if !slices.Contains(resolvedPaths, p) {
			resolvedPaths = append(resolvedPaths, p)
		}
	}

	if len(resolvedPaths) == 0 {
		return nil, report(), nil
	}

	// Get path info for all paths and their closures
	slog.Debug("Getting path info", "count", len(resolvedPaths))

	pathInfos, err := GetPathInfoRecursive(ctx, resolvedPaths, c.NixEnv)
	if err != nil {
		return nil, nil, fmt.Errorf("getting path info: %w", err)
	}

	slog.Debug("Found paths in closure", "count", len(pathInfos))

	// Collect all closure paths to return to the caller. This includes paths
	// from closures skipped by the size filter below, so callers (e.g. the
	// hook queue) treat them as handled instead of retrying forever.
	closurePaths := make([]string, 0, len(pathInfos))
	for storePath := range pathInfos {
		closurePaths = append(closurePaths, storePath)
	}

	// Apply the server's upload filters: upstream-cache filtering first, then
	// the max NAR size filter.
	resolvedPaths, pathInfos, upstreamFilteredPaths, skipped := c.applyUploadFilters(ctx, resolvedPaths, pathInfos)

	for p, why := range skipped.Reasons {
		reports[p] = PathReport{Skipped: why}
	}

	if len(resolvedPaths) == 0 {
		slog.Warn("All closures skipped by server max NAR size, nothing to upload")

		return closurePaths, report(), nil
	}

	realisations := c.queryRealisations(ctx, pathInfos, named)

	// Prepare closures - one per top-level path
	result, err := prepareClosures(resolvedPaths, pathInfos, realisations, upstreamFilteredPaths)
	if err != nil {
		return nil, nil, fmt.Errorf("preparing closures: %w", err)
	}

	if len(result.LogPathsByKey) > 0 {
		slog.Debug("Found build logs", "count", len(result.LogPathsByKey))
	}

	if len(result.RealisationsByKey) > 0 {
		slog.Debug("Found realisations for CA derivations", "count", len(result.RealisationsByKey))
	}

	// Create pending closures and collect what needs uploading
	route, pendingByClosureID, err := c.createPending(ctx, result.Closures)
	if err != nil {
		return nil, nil, fmt.Errorf("creating pending closures: %w", err)
	}

	pendingObjects := make(map[string]PendingObject)
	for _, objs := range pendingByClosureID {
		maps.Copy(pendingObjects, objs)
	}

	// Calculate how many paths are already cached vs need uploading
	// Count NAR objects in pendingObjects (each NAR corresponds to one store path)
	newPaths := 0

	for key := range pendingObjects {
		if strings.HasPrefix(key, "nar/") {
			newPaths++
		}
	}

	uploadedPathCount := len(pathInfos)
	for path := range upstreamFilteredPaths {
		if _, ok := pathInfos[path]; ok {
			uploadedPathCount--
		}
	}

	cachedPaths := uploadedPathCount - newPaths

	slog.Info(fmt.Sprintf("Uploading %d paths to %s (%d already cached)", newPaths, c.baseURL.Hostname(), cachedPaths))
	slog.Debug("Need to upload objects", "pending", len(pendingObjects), "closures", len(pendingByClosureID))

	// Upload all pending objects and collect narinfo metadata
	narinfoMetadata, err := c.UploadPendingObjects(ctx, &UploadContext{
		PendingObjects: pendingObjects,
		PathInfoByHash: result.PathInfoByHash,
		NARKeyToHash:   result.NARKeyToHash,
		LogPathsByKey:  result.LogPathsByKey,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("uploading objects: %w", err)
	}

	slog.Debug("Uploaded all objects", "narinfos", len(narinfoMetadata))

	narinfosByClosureID, realisationsByClosureID := groupByClosure(pendingByClosureID, narinfoMetadata, result.RealisationsByKey)

	// Sign narinfos and realisations for each closure and upload them
	if err := c.SignAndUploadNarinfos(ctx, route, narinfosByClosureID, realisationsByClosureID, pendingObjects, reports); err != nil {
		return nil, nil, fmt.Errorf("signing and uploading narinfos: %w", err)
	}

	// Complete all pending closures (all objects including narinfos are now uploaded)
	for id := range pendingByClosureID {
		if err := c.CompletePendingClosure(ctx, route, id); err != nil {
			return nil, nil, fmt.Errorf("completing pending closure %s: %w", id, err)
		}
	}

	duration := time.Since(startTime)
	slog.Info(fmt.Sprintf("Upload complete. (%s)", duration.Round(time.Millisecond)))

	return closurePaths, report(), nil
}

// groupByClosure groups what to sign by pending closure; the server signs
// only a closure's own objects.
func groupByClosure(
	pendingByClosureID map[string]map[string]PendingObject,
	narinfoMetadata map[string]NarinfoMetadata,
	realisationsByKey map[string]*RealisationInfo,
) (map[string]map[string]NarinfoMetadata, map[string]map[string]*RealisationInfo) {
	narinfosByClosureID := make(map[string]map[string]NarinfoMetadata)
	realisationsByClosureID := make(map[string]map[string]*RealisationInfo)

	for id, closurePending := range pendingByClosureID {
		closureNarinfos := make(map[string]NarinfoMetadata)
		closureRealisations := make(map[string]*RealisationInfo)

		for key, obj := range closurePending {
			if meta, ok := narinfoMetadata[key]; ok {
				closureNarinfos[key] = meta
			}

			if obj.Type == string(ObjectTypeRealisation) {
				if r, ok := realisationsByKey[key]; ok {
					closureRealisations[key] = r
				} else {
					slog.Warn("Realisation not found", "key", key)
				}
			}
		}

		narinfosByClosureID[id] = closureNarinfos
		if len(closureRealisations) > 0 {
			realisationsByClosureID[id] = closureRealisations
		}
	}

	return narinfosByClosureID, realisationsByClosureID
}
