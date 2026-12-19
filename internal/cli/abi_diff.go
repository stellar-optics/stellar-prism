package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/spf13/cobra"

	"github.com/stellar-optics/stellar-prism/pkg/abi"
	prismrpc "github.com/stellar-optics/stellar-prism/pkg/rpc"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// newABIDiffCmd builds `prism abi diff <old> <new>`.
func newABIDiffCmd(g *globalFlags, stdout, stderr io.Writer) *cobra.Command {
	var asJSON bool

	cmd := &cobra.Command{
		Use:   "diff <old> <new>",
		Short: "Compare two contract ABIs and classify breaking changes",
		Long: `Resolve two contract specs, compare them, and report added, removed and
changed functions, struct fields, union variants, enum variants, error codes
and events. Each change is classified as compatible or breaking for consumers
of prism's decoded output.

Each side can be a contract ID (its current on-chain WASM), a WASM hash
(64 hex characters), or a local .wasm / spec .json file. When a side needs
RPC, the client is opened only for that lookup.

Exit code 2 means at least one breaking change was found, so the command can
gate CI.`,
		Example: `  prism abi diff ./old.wasm ./new.wasm
  prism abi diff CBGSB... CBGSC...
  prism abi diff <old-wasm-hash> <new-wasm-hash> --json`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			oldPath, newPath := args[0], args[1]
			needsRPC := !isABISpecFile(oldPath) || !isABISpecFile(newPath)
			var client prismrpc.Client
			var closeClient func()
			if needsRPC {
				var err error
				client, closeClient, err = openClient(g, stderr)
				if err != nil {
					return err
				}
				defer closeClient()
			}

			resolve := func(input string) (*contractSpec, error) {
				if isABISpecFile(input) {
					return loadContractSpec(input, input)
				}
				if isWASMHash(input) {
					return resolveWASMHashSpec(cmd.Context(), client, input)
				}
				if _, err := contractInstanceKey(input); err != nil {
					return nil, err
				}
				cache, err := stream.NewABICache(stream.ABICacheOptions{})
				if err != nil {
					return nil, fmt.Errorf("initialising contract spec cache: %w", err)
				}
				return resolveContractSpecWithCache(cmd.Context(), client, input, cache)
			}

			oldSpec, err := resolve(oldPath)
			if err != nil {
				return err
			}
			newSpec, err := resolve(newPath)
			if err != nil {
				return err
			}

			report := abi.Diff(toABISpec(oldSpec), toABISpec(newSpec))
			if asJSON {
				doc := struct {
					Old      string       `json:"old"`
					New      string       `json:"new"`
					Breaking bool         `json:"breaking"`
					Changes  []abi.Change `json:"changes"`
				}{
					Old:      oldPath,
					New:      newPath,
					Breaking: report.Breaking(),
					Changes:  report.Changes,
				}
				if doc.Changes == nil {
					doc.Changes = []abi.Change{}
				}
				enc := json.NewEncoder(stdout)
				enc.SetIndent("", "  ")
				enc.SetEscapeHTML(false)
				if err := enc.Encode(doc); err != nil {
					return fmt.Errorf("encoding ABI diff: %w", err)
				}
			} else if err := writeABIDiff(stdout, oldPath, newPath, report); err != nil {
				return err
			}

			if report.Breaking() {
				return &ExitCodeError{Code: 2, Message: "breaking ABI changes found"}
			}
			return nil
		},
	}

	cmd.Flags().BoolVar(&asJSON, "json", false, "emit the diff as JSON")
	return cmd
}

func toABISpec(s *contractSpec) *abi.Spec {
	return &abi.Spec{
		Functions: s.Functions,
		Structs:   s.Structs,
		Unions:    s.Unions,
		Enums:     s.Enums,
		Errors:    s.Errors,
		Events:    s.Events,
	}
}

func writeABIDiff(w io.Writer, oldPath, newPath string, report abi.Report) error {
	if _, err := fmt.Fprintf(w, "old: %s\nnew: %s\n", oldPath, newPath); err != nil {
		return fmt.Errorf("writing diff header: %w", err)
	}
	if len(report.Changes) == 0 {
		if _, err := fmt.Fprintln(w, "\nno ABI changes"); err != nil {
			return fmt.Errorf("writing diff summary: %w", err)
		}
		return nil
	}
	breaking, compatible := 0, 0
	for _, change := range report.Changes {
		label := strings.ToUpper(string(change.Classification))
		if change.Classification == abi.Breaking {
			breaking++
		} else {
			compatible++
		}
		line := fmt.Sprintf("%s %s %s: %s", label, change.Category, change.Name, change.Action)
		if change.Detail != "" {
			line += " (" + change.Detail + ")"
		}
		if _, err := fmt.Fprintln(w, line); err != nil {
			return fmt.Errorf("writing diff change: %w", err)
		}
	}
	if _, err := fmt.Fprintf(w, "\n%d breaking, %d compatible change(s)\n", breaking, compatible); err != nil {
		return fmt.Errorf("writing diff summary: %w", err)
	}
	return nil
}
