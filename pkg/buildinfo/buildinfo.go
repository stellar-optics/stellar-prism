// Package buildinfo reports the metadata of the running prism binary: its
// version, VCS revision, Go version, and the versions of the Stellar SDK
// modules it was built with.
package buildinfo

import (
	"runtime/debug"
	"strconv"
)

const (
	// StellarGoSDKPath is the import path of the Stellar Go SDK module.
	StellarGoSDKPath = "github.com/stellar/go-stellar-sdk"
	// StellarXDRLensPath is the import path of the stellar-xdr-lens module.
	StellarXDRLensPath = "github.com/stellar-optics/stellar-xdr-lens"
)

// Info is the complete build identity of the running binary.
//
// The JSON keys are stable: scripts may depend on them.
type Info struct {
	Version        string `json:"version"`
	Commit         string `json:"commit"`
	CommitTime     string `json:"commit_time"`
	Modified       bool   `json:"modified"`
	GoVersion      string `json:"go_version"`
	StellarGoSDK   string `json:"go_stellar_sdk"`
	StellarXDRLens string `json:"stellar_xdr_lens"`
}

// Read returns the build information for the running binary. versionOverride
// is used when it is non-empty and not "dev", so a version set at link time
// through -ldflags takes precedence over the module version.
func Read(versionOverride string) Info {
	bi, ok := debug.ReadBuildInfo()
	return FromDebug(bi, ok, versionOverride)
}

// FromDebug converts a runtime/debug.BuildInfo into Info. It is exported so
// callers can substitute a synthetic BuildInfo in tests.
func FromDebug(bi *debug.BuildInfo, ok bool, versionOverride string) Info {
	info := Info{Version: "dev"}
	if ok && bi != nil {
		info.GoVersion = bi.GoVersion
		if bi.Main.Version != "" && bi.Main.Version != "(devel)" {
			info.Version = bi.Main.Version
		}
		for _, s := range bi.Settings {
			switch s.Key {
			case "vcs.revision":
				info.Commit = s.Value
			case "vcs.time":
				info.CommitTime = s.Value
			case "vcs.modified":
				if modified, err := strconv.ParseBool(s.Value); err == nil {
					info.Modified = modified
				}
			}
		}
		for _, dep := range bi.Deps {
			if dep == nil {
				continue
			}
			switch dep.Path {
			case StellarGoSDKPath:
				info.StellarGoSDK = dep.Version
			case StellarXDRLensPath:
				info.StellarXDRLens = dep.Version
			}
		}
	}
	// A version set at link time always wins over the module version.
	if versionOverride != "" && versionOverride != "dev" {
		info.Version = versionOverride
	}
	if info.Version == "" {
		info.Version = "dev"
	}
	return info
}
