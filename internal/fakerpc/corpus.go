package fakerpc

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
)

// CorpusManifest mirrors testdata/rpc/manifest.json. The field names are the
// on-disk format shared with stellar-xdr-lens's corpus manifest where possible.
type CorpusManifest struct {
	Source   string                   `json:"source"`
	Captured string                   `json:"captured,omitempty"`
	Note     string                   `json:"note,omitempty"`
	Fixtures map[string]CorpusFixture `json:"fixtures"`
}

// CorpusFixture describes one captured RPC fixture. File fields are relative
// to the corpus directory and may be empty when the fixture has no response
// for that method.
type CorpusFixture struct {
	Ledger          uint32 `json:"ledger"`
	ProtocolVersion int    `json:"protocol_version,omitempty"`
	Captured        string `json:"captured,omitempty"`
	Source          string `json:"source,omitempty"`
	Description     string `json:"description,omitempty"`
	GetEvents       string `json:"get_events,omitempty"`
	GetTransactions string `json:"get_transactions,omitempty"`
	GetLedgers      string `json:"get_ledgers,omitempty"`
}

// Corpus is the combined universe of events, transactions and ledgers loaded
// from a testdata/rpc directory.
type Corpus struct {
	Manifest     CorpusManifest
	Events       []protocol.EventInfo
	Transactions []protocol.TransactionInfo
	Ledgers      []protocol.LedgerInfo
}

// LoadCorpus reads dir/manifest.json and every response file it references.
// Fixtures are loaded in sorted name order so the result is deterministic.
func LoadCorpus(dir string) (*Corpus, error) {
	manifestPath := filepath.Join(dir, "manifest.json")
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		return nil, fmt.Errorf("reading corpus manifest: %w", err)
	}
	var manifest CorpusManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return nil, fmt.Errorf("decoding corpus manifest: %w", err)
	}

	names := make([]string, 0, len(manifest.Fixtures))
	for name := range manifest.Fixtures {
		names = append(names, name)
	}
	sort.Strings(names)

	corpus := &Corpus{Manifest: manifest}
	for _, name := range names {
		fixture := manifest.Fixtures[name]
		if fixture.GetEvents != "" {
			var resp protocol.GetEventsResponse
			if err := readCorpusJSON(dir, fixture.GetEvents, &resp); err != nil {
				return nil, fmt.Errorf("fixture %s get_events: %w", name, err)
			}
			corpus.Events = append(corpus.Events, resp.Events...)
		}
		if fixture.GetTransactions != "" {
			var resp protocol.GetTransactionsResponse
			if err := readCorpusJSON(dir, fixture.GetTransactions, &resp); err != nil {
				return nil, fmt.Errorf("fixture %s get_transactions: %w", name, err)
			}
			corpus.Transactions = append(corpus.Transactions, resp.Transactions...)
		}
		if fixture.GetLedgers != "" {
			var resp protocol.GetLedgersResponse
			if err := readCorpusJSON(dir, fixture.GetLedgers, &resp); err != nil {
				return nil, fmt.Errorf("fixture %s get_ledgers: %w", name, err)
			}
			corpus.Ledgers = append(corpus.Ledgers, resp.Ledgers...)
		}
	}

	sort.Slice(corpus.Events, func(i, j int) bool { return corpus.Events[i].ID < corpus.Events[j].ID })
	sort.Slice(corpus.Transactions, func(i, j int) bool {
		return transactionToid(corpus.Transactions[i]) < transactionToid(corpus.Transactions[j])
	})
	sort.Slice(corpus.Ledgers, func(i, j int) bool { return corpus.Ledgers[i].Sequence < corpus.Ledgers[j].Sequence })
	return corpus, nil
}

func readCorpusJSON(dir, name string, target any) error {
	raw, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		return err
	}
	if err := json.Unmarshal(raw, target); err != nil {
		return fmt.Errorf("decoding %s: %w", name, err)
	}
	return nil
}

// NewCorpusServer returns a fake serving the loaded corpus through getEvents,
// getTransactions and getLedgers.
func NewCorpusServer(corpus *Corpus, opts ...Option) *Server {
	server := &Server{
		pageLimit: 100,
		script:    map[int]Behaviour{},
		tx:        map[string]protocol.GetTransactionResponse{},
		entries:   map[string]protocol.LedgerEntryResult{},
	}
	if corpus != nil {
		server.events = append([]protocol.EventInfo(nil), corpus.Events...)
		server.transactions = append([]protocol.TransactionInfo(nil), corpus.Transactions...)
		server.ledgers = append([]protocol.LedgerInfo(nil), corpus.Ledgers...)
		updateCorpusBounds(server)
	}
	for _, opt := range opts {
		opt(server)
	}
	return server
}

func updateCorpusBounds(server *Server) {
	oldest, latest := uint32(0), uint32(0)
	note := func(seq uint32) {
		if seq == 0 {
			return
		}
		if oldest == 0 || seq < oldest {
			oldest = seq
		}
		if latest == 0 || seq > latest {
			latest = seq
		}
	}
	for _, e := range server.events {
		if e.Ledger > 0 {
			note(uint32(e.Ledger)) //nolint:gosec // test data
		}
	}
	for _, tx := range server.transactions {
		note(tx.Ledger)
	}
	for _, l := range server.ledgers {
		note(l.Sequence)
	}
	if server.oldest == 0 {
		server.oldest = oldest
	}
	if server.latest == 0 {
		server.latest = latest
	}
}
