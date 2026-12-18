package cli

import (
	"strings"
	"testing"
)

func TestHABackendFlagValidation(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{
			name:    "unknown backend rejected",
			args:    []string{"events", "--from", "100", "--ha-backend", "consul"},
			wantErr: `invalid --ha-backend "consul"`,
		},
		{
			name:    "file backend requires lease file",
			args:    []string{"events", "--from", "100", "--ha-backend", "file"},
			wantErr: "--ha-backend file requires --ha-lease-file",
		},
		{
			name:    "postgres backend requires dsn",
			args:    []string{"events", "--from", "100", "--ha-backend", "postgres"},
			wantErr: "--ha-backend postgres requires",
		},
		{
			name:    "redis backend requires url",
			args:    []string{"events", "--from", "100", "--ha-backend", "redis"},
			wantErr: "--ha-backend redis requires",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(envPGDSN, "")
			t.Setenv("PRISM_STATE_REDIS_URL", "")

			_, _, err := run(t, tc.args...)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("error = %q, want substring %q", err.Error(), tc.wantErr)
			}
		})
	}
}
