package client_test

import (
	"encoding/json"
	"fmt"
	"slices"
	"testing"

	"github.com/Mic92/niks3/client"
)

func TestFindUpstreamCachedPaths(t *testing.T) {
	t.Parallel()

	const store = "/nix/store/"

	root := store + "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-root"
	publicDep := store + "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-public"
	unsignedDep := store + "cccccccccccccccccccccccccccccccc-local"
	otherUpstream := store + "dddddddddddddddddddddddddddddddd-other"
	colonless := store + "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee-colonless"

	pathInfos := map[string]*client.PathInfo{
		root: {
			Path:       root,
			References: []string{publicDep, unsignedDep, otherUpstream, colonless},
			Signatures: []string{"cache.nixos.org-1:root-sig"},
			NarSize:    100,
		},
		publicDep: {
			Path:       publicDep,
			Signatures: []string{"cache.nixos.org-1:public-sig"},
			NarSize:    10_000,
		},
		unsignedDep: {
			Path:    unsignedDep,
			NarSize: 1_000,
		},
		otherUpstream: {
			Path:       otherUpstream,
			Signatures: []string{"other-cache-1:other-sig"},
			NarSize:    500,
		},
		colonless: {
			Path:       colonless,
			Signatures: []string{"cache.nixos.org-1"},
			NarSize:    50,
		},
	}

	t.Run("filter disabled skips nothing", func(t *testing.T) {
		t.Parallel()

		skipped, stats := client.FindUpstreamCachedPaths([]string{root}, pathInfos, nil)
		if stats.Paths != 0 || stats.NarBytes != 0 {
			t.Errorf("stats = %+v, want zero", stats)
		}

		if len(skipped) != 0 {
			t.Errorf("skipped = %v, want none", skipped)
		}
	})

	t.Run("signed dependency is skipped but root and unsigned dependencies stay", func(t *testing.T) {
		t.Parallel()

		skipped, stats := client.FindUpstreamCachedPaths(
			[]string{root},
			pathInfos,
			[]string{"cache.nixos.org-1"},
		)

		if stats.Paths != 1 || stats.NarBytes != publicDepNarSize {
			t.Errorf("stats = %+v, want 1 path / %d bytes", stats, publicDepNarSize)
		}

		if _, ok := skipped[publicDep]; !ok {
			t.Errorf("public dependency %s was not skipped", publicDep)
		}

		for _, path := range []string{root, unsignedDep, otherUpstream, colonless} {
			if _, ok := skipped[path]; ok {
				t.Errorf("path %s was unexpectedly skipped", path)
			}
		}

		if len(pathInfos) != 5 {
			t.Errorf("pathInfos changed to %d entries, want 5", len(pathInfos))
		}
	})

	t.Run("multiple upstream keys match", func(t *testing.T) {
		t.Parallel()

		skipped, stats := client.FindUpstreamCachedPaths(
			[]string{root},
			pathInfos,
			[]string{"other-cache-1", "cache.nixos.org-1"},
		)

		if stats.Paths != 2 || stats.NarBytes != publicDepNarSize+500 {
			t.Errorf("stats = %+v, want 2 paths", stats)
		}

		if _, ok := skipped[publicDep]; !ok {
			t.Errorf("public dependency %s was not skipped", publicDep)
		}

		if _, ok := skipped[otherUpstream]; !ok {
			t.Errorf("other upstream dependency %s was not skipped", otherUpstream)
		}
	})

	t.Run("only exact key names match", func(t *testing.T) {
		t.Parallel()

		prefixed := store + "ffffffffffffffffffffffffffffffff-prefixed"
		infos := map[string]*client.PathInfo{
			root: {
				Path:       root,
				References: []string{prefixed},
				NarSize:    100,
			},
			prefixed: {
				Path:       prefixed,
				Signatures: []string{"cache.nixos.org-10:prefix-sig"},
				NarSize:    50,
			},
		}

		skipped, stats := client.FindUpstreamCachedPaths(
			[]string{root},
			infos,
			[]string{"cache.nixos.org-1"},
		)

		if stats.Paths != 0 {
			t.Errorf("stats = %+v, want zero", stats)
		}

		if len(skipped) != 0 {
			t.Errorf("skipped = %v, want none", skipped)
		}
	})
}

func TestPrepareClosuresExcludingUpstreamPaths(t *testing.T) {
	t.Parallel()

	const store = "/nix/store/"

	root := store + "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-root"
	publicDep := store + "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-public"
	privateDep := store + "cccccccccccccccccccccccccccccccc-private"
	otherPublic := store + "dddddddddddddddddddddddddddddddd-other-public"
	leaf := store + "ffffffffffffffffffffffffffffffff-leaf"

	pathInfos := map[string]*client.PathInfo{
		root:        testPathInfo(t, "1", root, 100, []string{publicDep}, nil),
		publicDep:   testPathInfo(t, "2", publicDep, 200, []string{privateDep}, []string{"cache.nixos.org-1:public"}),
		privateDep:  testPathInfo(t, "3", privateDep, 300, []string{otherPublic}, nil),
		otherPublic: testPathInfo(t, "4", otherPublic, 400, []string{leaf}, []string{"cache.nixos.org-1:other"}),
		leaf:        testPathInfo(t, "5", leaf, 500, nil, nil),
	}

	skipped, stats := client.FindUpstreamCachedPaths(
		[]string{root},
		pathInfos,
		[]string{"cache.nixos.org-1"},
	)
	if stats.Paths != 2 {
		t.Fatalf("stats.Paths = %d, want 2", stats.Paths)
	}

	result, err := client.PrepareClosuresExcluding([]string{root}, pathInfos, nil, skipped)
	if err != nil {
		t.Fatalf("PrepareClosuresExcluding: %v", err)
	}

	objects := make(map[string]client.ObjectWithRefs)
	for _, closure := range result.Closures {
		for _, obj := range closure.Objects {
			objects[obj.Key] = obj
		}
	}

	rootHash := storePathHash(t, root)
	publicHash := storePathHash(t, publicDep)
	privateHash := storePathHash(t, privateDep)
	otherPublicHash := storePathHash(t, otherPublic)
	leafHash := storePathHash(t, leaf)

	for _, want := range []string{rootHash + ".narinfo", privateHash + ".narinfo", leafHash + ".narinfo"} {
		if _, ok := objects[want]; !ok {
			t.Errorf("expected object %s in closure", want)
		}
	}

	for _, unwant := range []string{publicHash + ".narinfo", otherPublicHash + ".narinfo"} {
		if _, ok := objects[unwant]; ok {
			t.Errorf("uploaded path %s should have been excluded", unwant)
		}
	}

	rootNarinfo := objects[rootHash+".narinfo"]
	if slices.Contains(rootNarinfo.Refs, publicHash+".narinfo") {
		t.Errorf("root object refs include filtered dependency: %v", rootNarinfo.Refs)
	}

	if !slices.Contains(rootNarinfo.Refs, privateHash+".narinfo") {
		t.Errorf("root object refs do not contract through filtered dependency to private dep: %v", rootNarinfo.Refs)
	}

	privateNarinfo := objects[privateHash+".narinfo"]
	if slices.Contains(privateNarinfo.Refs, otherPublicHash+".narinfo") {
		t.Errorf("private dep object refs include filtered dependency: %v", privateNarinfo.Refs)
	}

	if !slices.Contains(privateNarinfo.Refs, leafHash+".narinfo") {
		t.Errorf("private dep object refs do not contract through filtered dependency to leaf: %v", privateNarinfo.Refs)
	}

	if got := result.PathInfoByHash[rootHash].References; len(got) != 1 || got[0] != publicDep {
		t.Errorf("root narinfo references = %v, want [%s]", got, publicDep)
	}
}

func TestFilterOversizedClosuresExcludingIgnoresExcludedPaths(t *testing.T) {
	t.Parallel()

	const store = "/nix/store/"

	root := store + "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-root"
	excluded := store + "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-excluded"

	pathInfos := map[string]*client.PathInfo{
		root:     testPathInfo(t, "1", root, 100, []string{excluded}, nil),
		excluded: testPathInfo(t, "2", excluded, 5000, nil, []string{"cache.nixos.org-1:public"}),
	}

	kept, _, skipped := client.FilterOversizedClosuresExcluding(
		[]string{root},
		pathInfos,
		200,
		map[string]struct{}{excluded: {}},
	)

	if len(kept) != 1 || kept[0] != root {
		t.Errorf("kept = %v, want [%s]", kept, root)
	}

	if skipped.Paths != 0 || skipped.NarBytes != 0 {
		t.Errorf("skipped = %+v, want none", skipped)
	}
}

func TestFilterOversizedClosuresExcludingSizeStatsIgnoreExcludedPaths(t *testing.T) {
	t.Parallel()

	const store = "/nix/store/"

	smallRoot := store + "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-small-root"
	skippedRoot := store + "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-skipped-root"
	big := store + "cccccccccccccccccccccccccccccccc-big"
	excluded := store + "dddddddddddddddddddddddddddddddd-excluded"

	pathInfos := map[string]*client.PathInfo{
		smallRoot:   testPathInfo(t, "1", smallRoot, 100, nil, nil),
		skippedRoot: testPathInfo(t, "2", skippedRoot, 100, []string{big, excluded}, nil),
		big:         testPathInfo(t, "3", big, 1000, nil, nil),
		excluded:    testPathInfo(t, "4", excluded, 5000, nil, nil),
	}

	kept, _, skipped := client.FilterOversizedClosuresExcluding(
		[]string{smallRoot, skippedRoot},
		pathInfos,
		200,
		map[string]struct{}{excluded: {}},
	)

	if len(kept) != 1 || kept[0] != smallRoot {
		t.Errorf("kept = %v, want [%s]", kept, smallRoot)
	}

	if skipped.Paths != 2 || skipped.NarBytes != 1100 {
		t.Errorf("skipped = %+v, want 2 paths / 1100 bytes", skipped)
	}
}

func testPathInfo(t *testing.T, narHashSuffix, storePath string, narSize uint64, refs, sigs []string) *client.PathInfo {
	t.Helper()

	var info client.PathInfo

	raw := fmt.Sprintf(`{"narHash":"sha256:%s","narSize":%d}`, narHashSuffix, narSize)
	if err := json.Unmarshal([]byte(raw), &info); err != nil {
		t.Fatalf("unmarshal path info: %v", err)
	}

	info.Path = storePath
	info.NarSize = narSize
	info.References = refs
	info.Signatures = sigs

	return &info
}

func storePathHash(t *testing.T, storePath string) string {
	t.Helper()

	hash, err := client.GetStorePathHash(storePath)
	if err != nil {
		t.Fatalf("GetStorePathHash(%s): %v", storePath, err)
	}

	return hash
}

const publicDepNarSize = 10_000
