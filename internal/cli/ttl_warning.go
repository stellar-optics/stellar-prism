package cli

import (
	"fmt"

	"github.com/spf13/cobra"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// ttlWarningFlags holds the raw values of the TTL warning threshold flags.
type ttlWarningFlags struct {
	ledgers    string
	persistent string
	temporary  string
}

// registerTTLWarningFlags adds the TTL warning threshold flags to cmd.
func registerTTLWarningFlags(cmd *cobra.Command, f *ttlWarningFlags) {
	cmd.Flags().StringVar(&f.ledgers, "ttl-warning-ledgers", "",
		"remaining TTL threshold for warnings: a ledger count or duration such as 7d "+
			"(5s per ledger; 0 disables; default: 1000 ledgers)")
	cmd.Flags().StringVar(&f.persistent, "ttl-warning-persistent-ledgers", "",
		"remaining TTL threshold for persistent entries; overrides --ttl-warning-ledgers (0 disables)")
	cmd.Flags().StringVar(&f.persistent, "ttl-warning-persistent", "",
		"alias for --ttl-warning-persistent-ledgers")
	cmd.Flags().StringVar(&f.temporary, "ttl-warning-temporary-ledgers", "",
		"remaining TTL threshold for temporary entries; overrides --ttl-warning-ledgers (0 disables)")
	cmd.Flags().StringVar(&f.temporary, "ttl-warning-temporary", "",
		"alias for --ttl-warning-temporary-ledgers")
	_ = cmd.Flags().MarkHidden("ttl-warning-persistent")
	_ = cmd.Flags().MarkHidden("ttl-warning-temporary")
}

// apply parses the flags that were set and writes them into q.
func (f *ttlWarningFlags) apply(cmd *cobra.Command, q *stream.StorageChangeQuery) error {
	changed := func(names ...string) bool {
		for _, name := range names {
			if cmd.Flags().Changed(name) {
				return true
			}
		}
		return false
	}
	parse := func(flag string, value string, target *uint32, set *bool) error {
		n, err := stream.ParseTTLWarningLedgers(value, stream.DefaultLedgerCloseTime)
		if err != nil {
			return fmt.Errorf("invalid --%s: %w", flag, err)
		}
		*target = n
		*set = true
		return nil
	}
	if changed("ttl-warning-ledgers") {
		if err := parse("ttl-warning-ledgers", f.ledgers, &q.TTLWarningLedgers, &q.TTLWarningLedgersSet); err != nil {
			return err
		}
	}
	if changed("ttl-warning-persistent-ledgers", "ttl-warning-persistent") {
		if err := parse("ttl-warning-persistent-ledgers", f.persistent, &q.TTLWarningPersistentLedgers, &q.TTLWarningPersistentLedgersSet); err != nil {
			return err
		}
	}
	if changed("ttl-warning-temporary-ledgers", "ttl-warning-temporary") {
		if err := parse("ttl-warning-temporary-ledgers", f.temporary, &q.TTLWarningTemporaryLedgers, &q.TTLWarningTemporaryLedgersSet); err != nil {
			return err
		}
	}
	return nil
}
