package server_test

import (
	"testing"
	"time"

	"github.com/Mic92/niks3/server"
)

func TestGetEnvOrDefaultDuration(t *testing.T) { //nolint:paralleltest // sets the environment
	const key = "NIKS3_TEST_DURATION"

	for _, c := range []struct {
		value   string
		want    time.Duration
		invalid bool
	}{
		{value: "", want: time.Hour},
		{value: "30m", want: 30 * time.Minute},
		{value: "0", want: 0},
		{value: "1 hour", invalid: true},
	} {
		t.Setenv(key, c.value)

		got, err := server.GetEnvOrDefaultDuration(key, time.Hour)
		if got != c.want || (err != nil) != c.invalid {
			t.Errorf("%q: got %v, %v", c.value, got, err)
		}
	}
}
