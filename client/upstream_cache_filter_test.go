package client_test

import (
	"testing"

	"github.com/Mic92/niks3/client"
)

func TestFilterUpstreamCachedPaths(t *testing.T) {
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

	t.Run("filter disabled keeps everything", func(t *testing.T) {
		t.Parallel()

		got, stats := client.FilterUpstreamCachedPaths([]string{root}, pathInfos, nil)
		if stats.Paths != 0 || stats.NarBytes != 0 {
			t.Errorf("stats = %+v, want zero", stats)
		}

		if len(got) != len(pathInfos) {
			t.Errorf("kept %d paths, want %d", len(got), len(pathInfos))
		}
	})

	t.Run("signed dependency is skipped but root and unsigned dependencies stay", func(t *testing.T) {
		t.Parallel()

		got, stats := client.FilterUpstreamCachedPaths(
			[]string{root},
			pathInfos,
			[]string{"cache.nixos.org-1"},
		)

		if stats.Paths != 1 || stats.NarBytes != publicDepNarSize {
			t.Errorf("stats = %+v, want 1 path / %d bytes", stats, publicDepNarSize)
		}

		if _, ok := got[publicDep]; ok {
			t.Errorf("public dependency %s was not filtered", publicDep)
		}

		for _, path := range []string{root, unsignedDep, otherUpstream, colonless} {
			if _, ok := got[path]; !ok {
				t.Errorf("path %s was unexpectedly filtered", path)
			}
		}
	})

	t.Run("multiple upstream keys match", func(t *testing.T) {
		t.Parallel()

		got, stats := client.FilterUpstreamCachedPaths(
			[]string{root},
			pathInfos,
			[]string{"other-cache-1", "cache.nixos.org-1"},
		)

		if stats.Paths != 2 || stats.NarBytes != publicDepNarSize+500 {
			t.Errorf("stats = %+v, want 2 paths", stats)
		}

		if _, ok := got[publicDep]; ok {
			t.Errorf("public dependency %s was not filtered", publicDep)
		}

		if _, ok := got[otherUpstream]; ok {
			t.Errorf("other upstream dependency %s was not filtered", otherUpstream)
		}
	})

	t.Run("only exact key names match", func(t *testing.T) {
		t.Parallel()

		got, stats := client.FilterUpstreamCachedPaths(
			[]string{root},
			map[string]*client.PathInfo{
				root: {
					Signatures: []string{"cache.nixos.org-10:prefix-sig"},
					NarSize:    100,
				},
			},
			[]string{"cache.nixos.org-1"},
		)

		if stats.Paths != 0 {
			t.Errorf("stats = %+v, want zero", stats)
		}

		if len(got) != 1 {
			t.Errorf("kept %d paths, want 1", len(got))
		}
	})
}

const publicDepNarSize = 10_000
