package cli

import (
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

func newOperationsCmd(g *globalFlags, stdout, stderr io.Writer) *cobra.Command {
	var (
		sf             streamFlags
		types          []string
		sourceAccounts []string
		source         string
		horizonURL     string
	)

	cmd := &cobra.Command{
		Use:   "operations",
		Short: "Stream individual transaction operations",
		Long: `Deconstruct transactions into deterministic operation records.

Use --type and --source-account to narrow the stream, and --follow to keep
watching new ledgers.

With --source horizon, operations are read from Horizon's /operations
text/event-stream endpoint instead of Soroban RPC. The bridge reconnects with
exponential backoff and preserves its Last-Event-ID cursor across drops.`,
		Example: `  prism operations --type payment --type invoke_host_function --follow
  prism operations --source-account G... --json
  prism operations --source horizon --horizon-url https://horizon.stellar.org --follow`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			source = strings.ToLower(strings.TrimSpace(source))
			switch source {
			case "", "rpc":
				source = "rpc"
			case "horizon":
			default:
				return fmt.Errorf("unknown --source %q; expected rpc or horizon", source)
			}
			if source == "horizon" {
				if g.dryRun {
					return fmt.Errorf("--dry-run is not supported with --source horizon")
				}
				if !sf.follow {
					return fmt.Errorf("--source horizon requires --follow")
				}
				if cmd.Flags().Changed("since") {
					return fmt.Errorf("--since is resolved against Soroban RPC and cannot be used with --source horizon")
				}
				if sf.backfillWorkers > 1 {
					return fmt.Errorf("--backfill-workers cannot be used with --source horizon")
				}
				if strings.TrimSpace(horizonURL) == "" {
					horizonURL = os.Getenv("PRISM_HORIZON_URL")
				}
				if strings.TrimSpace(horizonURL) == "" {
					horizonURL = "https://horizon.stellar.org"
				}
				sf.stateKey = stateKey("operations", "source", "horizon", filterPart("type", types), filterPart("source-account", sourceAccounts))
				newSource := func(uint32) (stream.Source, error) {
					return stream.NewHorizonStreamSource(nil, stream.HorizonStreamQuery{
						HorizonURL:     horizonURL,
						Endpoint:       "operations",
						Types:          types,
						SourceAccounts: sourceAccounts,
						StartLedger:    sf.from,
						PageLimit:      sf.pageSize,
						Follow:         true,
					}), nil
				}
				return runStream(cmd, nil, newSource, sf.from, &sf, g, stdout, stderr)
			}
			if err := sf.validate(cmd); err != nil {
				return err
			}
			client, closeClient, err := openClient(g, stderr)
			if err != nil {
				return err
			}
			defer closeClient()
			sf.stateKey = stateKey("operations", filterPart("type", types), filterPart("source-account", sourceAccounts))
			newSource := func(startLedger uint32) (stream.Source, error) {
				return stream.NewOperationSource(client, stream.OperationQuery{
					StartLedger: startLedger, PageLimit: sf.pageSize,
					Types: types, SourceAccounts: sourceAccounts,
				})
			}
			return runStream(cmd, client, newSource, sf.from, &sf, g, stdout, stderr)
		},
	}
	sf.register(cmd, stream.DefaultTransactionPageLimit)
	cmd.Flags().StringVar(&source, "source", "rpc", `record source: "rpc" (Soroban RPC) or "horizon" (Horizon operations SSE)`)
	cmd.Flags().StringVar(&horizonURL, "horizon-url", "", "Horizon base URL for --source horizon (default $PRISM_HORIZON_URL or https://horizon.stellar.org)")
	cmd.Flags().StringSliceVar(&types, "type", nil, "operation type to include, such as payment or invoke_host_function")
	cmd.Flags().StringSliceVar(&sourceAccounts, "source-account", nil, "operation source account to include; repeatable")
	registerFlagCompletion(cmd, "type", "payment", "invoke_host_function", "change_trust", "manage_sell_offer")
	registerFlagCompletion(cmd, "source", "rpc", "horizon")
	registerFlagCompletion(cmd, "gap-strategy", string(stream.GapFail), string(stream.GapResume), string(stream.GapArchive))
	return cmd
}
