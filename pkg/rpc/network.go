package rpc

import (
	"context"
	"fmt"
	"strings"

	"github.com/stellar/go-stellar-sdk/network"
	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
)

// NetworkClient is the optional RPC capability used to identify a chain.
type NetworkClient interface {
	GetNetwork(context.Context) (protocol.GetNetworkResponse, error)
}

// VersionInfoClient is the optional RPC capability used to inspect the
// server's RPC, captive-core, and protocol versions at startup.
type VersionInfoClient interface {
	GetVersionInfo(context.Context) (protocol.GetVersionInfoResponse, error)
}

// EndpointVersionInfo holds the version metadata reported by one RPC endpoint.
type EndpointVersionInfo struct {
	Endpoint string
	Info     protocol.GetVersionInfoResponse
	Err      error
}

// ProtocolRange defines an inclusive range of Stellar protocol versions.
type ProtocolRange struct {
	Min uint32
	Max uint32
}

// Contains reports whether version falls within the inclusive range [Min, Max].
func (r ProtocolRange) Contains(version uint32) bool {
	return version >= r.Min && version <= r.Max
}

// SupportedProtocols is the inclusive range of Stellar protocol versions that
// prism's bundled Stellar SDK is known to decode.
var SupportedProtocols = ProtocolRange{Min: 20, Max: 25}

// CheckProtocolVersion reports whether protocolVersion is within
// SupportedProtocols. A zero version indicates the server did not report a
// protocol version and returns nil.
func CheckProtocolVersion(protocolVersion uint32) error {
	if protocolVersion == 0 {
		return nil
	}
	if protocolVersion > SupportedProtocols.Max {
		return fmt.Errorf(
			"RPC reports protocol version %d, which is newer than the maximum supported protocol %d (supported range: %d-%d)",
			protocolVersion, SupportedProtocols.Max, SupportedProtocols.Min, SupportedProtocols.Max,
		)
	}
	if protocolVersion < SupportedProtocols.Min {
		return fmt.Errorf(
			"RPC reports protocol version %d, which is older than the minimum supported protocol %d (supported range: %d-%d)",
			protocolVersion, SupportedProtocols.Min, SupportedProtocols.Min, SupportedProtocols.Max,
		)
	}
	return nil
}

// ExpectedPassphrase returns the canonical passphrase for a named preset.
func ExpectedPassphrase(preset string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(preset)) {
	case "testnet":
		return network.TestNetworkPassphrase, nil
	case "mainnet":
		return network.PublicNetworkPassphrase, nil
	case "futurenet":
		return network.FutureNetworkPassphrase, nil
	case "standalone":
		return "Standalone Network ; February 2017", nil
	default:
		return "", fmt.Errorf("unknown network preset %q: want testnet, mainnet, futurenet, or standalone", preset)
	}
}

// ValidateNetwork verifies that the endpoint reports the passphrase selected
// by preset. It fails before a stream starts, preventing accidental writes to
// the wrong Stellar network.
func ValidateNetwork(ctx context.Context, client NetworkClient, preset string) error {
	expected, err := ExpectedPassphrase(preset)
	if err != nil {
		return err
	}
	actual, err := client.GetNetwork(ctx)
	if err != nil {
		return fmt.Errorf("get network: %w", err)
	}
	if actual.Passphrase != expected {
		return fmt.Errorf("network mismatch: --network %s expects %q, but RPC reports %q", strings.ToLower(preset), expected, actual.Passphrase)
	}
	return nil
}
