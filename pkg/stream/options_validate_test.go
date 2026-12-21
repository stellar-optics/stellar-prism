package stream_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

func TestOptionsValidate(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		opts stream.Options
		want string
	}{
		{name: "valid defaults", opts: stream.Options{}},
		{name: "valid resume", opts: stream.Options{GapStrategy: stream.GapResume}},
		{name: "invalid gap strategy", opts: stream.Options{GapStrategy: "skip"}, want: "fail"},
		{name: "negative limit", opts: stream.Options{Limit: -1}, want: "limit"},
		{name: "negative max retries", opts: stream.Options{MaxRetries: -1}, want: "retries"},
		{name: "negative max gap recoveries", opts: stream.Options{MaxGapRecoveries: -1}, want: "gap recoveries"},
		{name: "negative backfill workers", opts: stream.Options{BackfillWorkers: -1}, want: "backfill workers"},
		{name: "negative poll interval", opts: stream.Options{PollInterval: -time.Second}, want: "poll interval"},
		{name: "negative adaptive min", opts: stream.Options{AdaptiveMin: -time.Second}, want: "adaptive min"},
		{name: "negative adaptive max", opts: stream.Options{AdaptiveMax: -time.Second}, want: "adaptive max"},
		{
			name: "adaptive max below min",
			opts: stream.Options{AdaptiveMin: 10 * time.Second, AdaptiveMax: time.Second},
			want: "adaptive max",
		},
		{name: "unknown checkpoint mode", opts: stream.Options{CheckpointMode: "batch"}, want: "checkpoint mode"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.opts.Validate()
			if tc.want == "" {
				if err != nil {
					t.Fatalf("Validate() error = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("Validate() error = nil, want one containing %q", tc.want)
			}
			if !strings.Contains(strings.ToLower(err.Error()), tc.want) {
				t.Errorf("Validate() error = %q, want it to contain %q", err, tc.want)
			}
		})
	}
}

func TestNewTailerRejectsInvalidOptions(t *testing.T) {
	t.Parallel()

	tailer, err := stream.NewTailer(plainSource{name: "plain"}, &collector{}, stream.Options{GapStrategy: "bogus"})
	if err == nil {
		t.Fatal("NewTailer() error = nil, want an invalid strategy error")
	}
	if tailer != nil {
		t.Error("NewTailer() returned a tailer alongside an error")
	}
	for _, want := range []string{"fail", "resume"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("NewTailer() error = %q, want it to name %q", err, want)
		}
	}
}
