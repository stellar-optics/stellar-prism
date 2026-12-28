package cli

import (
	"strings"
	"testing"
	"time"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"

	"github.com/stellar-optics/stellar-prism/internal/fakerpc"
	"github.com/stellar-optics/stellar-prism/pkg/rpc"
)

func TestStartupVersionInfoWarnsOnFutureProtocol(t *testing.T) {
	srv := fakerpc.NewServer(
		fakerpc.MakeEvents(100, 2),
		fakerpc.WithVersionInfo(protocol.GetVersionInfoResponse{
			Version:            "99.0.0",
			CaptiveCoreVersion: "v99.0.0",
			ProtocolVersion:    99,
		}),
	)

	orig := newClient
	newClient = func(urls []string, timeout time.Duration, _ ...rpc.PoolOption) (rpc.Client, error) {
		return srv, nil
	}
	t.Cleanup(func() { newClient = orig })

	_, stderr, err := run(t, "events", "--from", "100", "--json", "--insecure-skip-network-check")
	if err != nil {
		t.Fatalf("events returned unexpected error: %v\nstderr: %s", err, stderr)
	}
	if srv.VersionInfoCalls() != 1 {
		t.Errorf("VersionInfoCalls() = %d, want 1", srv.VersionInfoCalls())
	}
	for _, want := range []string{
		"version=99.0.0",
		"captive_core=v99.0.0",
		"protocol=99",
		"warning:",
		"newer than the maximum supported protocol",
	} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr missing %q\nfull stderr:\n%s", want, stderr)
		}
	}
}

func TestStartupVersionInfoStrictProtocolFailsBeforeStreaming(t *testing.T) {
	srv := fakerpc.NewServer(
		fakerpc.MakeEvents(100, 2),
		fakerpc.WithVersionInfo(protocol.GetVersionInfoResponse{
			Version:            "99.0.0",
			CaptiveCoreVersion: "v99.0.0",
			ProtocolVersion:    99,
		}),
	)

	orig := newClient
	newClient = func(urls []string, timeout time.Duration, _ ...rpc.PoolOption) (rpc.Client, error) {
		return srv, nil
	}
	t.Cleanup(func() { newClient = orig })

	stdout, _, err := run(t, "events", "--from", "100", "--json", "--strict-protocol", "--insecure-skip-network-check")
	if err == nil {
		t.Fatal("events with --strict-protocol and protocol 99 succeeded, want error")
	}
	if !strings.Contains(err.Error(), "protocol version 99") {
		t.Errorf("error = %q, want mention of protocol version 99", err.Error())
	}
	if srv.Calls() != 0 {
		t.Errorf("GetEvents Calls() = %d, want 0 (must fail before streaming)", srv.Calls())
	}
	if stdout != "" {
		t.Errorf("stdout = %q, want empty output when failing before streaming", stdout)
	}
}
