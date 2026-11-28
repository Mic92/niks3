package main

import (
	"slices"
	"testing"
)

func TestQueueEntries(t *testing.T) {
	t.Parallel()

	got := queueEntries("/nix/store/a-x /nix/store/b-x-dev", "/nix/store/d-x.drv")
	want := []string{"/nix/store/d-x.drv^*", "/nix/store/a-x", "/nix/store/b-x-dev"}

	if !slices.Equal(got, want) {
		t.Errorf("queueEntries = %v, want %v", got, want)
	}

	if got := queueEntries("", "/nix/store/d-x.drv"); len(got) != 0 {
		t.Errorf("queueEntries without outputs = %v, want none", got)
	}
}
