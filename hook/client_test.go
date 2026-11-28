package hook_test

import (
	"slices"
	"testing"

	"github.com/Mic92/niks3/hook"
)

func TestSendPathsEmpty(t *testing.T) {
	t.Parallel()

	// Empty paths should return nil immediately without connecting.
	if err := hook.SendPaths("/nonexistent/socket", nil); err != nil {
		t.Fatalf("SendPaths failed for empty paths: %v", err)
	}

	if err := hook.SendPaths("/nonexistent/socket", []string{}); err != nil {
		t.Fatalf("SendPaths failed for empty slice: %v", err)
	}
}

func TestQueueEntries(t *testing.T) {
	t.Parallel()

	got := hook.QueueEntries("/nix/store/a-x /nix/store/b-x-dev", "/nix/store/d-x.drv")
	want := []string{"/nix/store/d-x.drv^*", "/nix/store/a-x", "/nix/store/b-x-dev"}

	if !slices.Equal(got, want) {
		t.Errorf("QueueEntries = %v, want %v", got, want)
	}

	if got := hook.QueueEntries("", "/nix/store/d-x.drv"); len(got) != 0 {
		t.Errorf("QueueEntries without outputs = %v, want none", got)
	}
}
