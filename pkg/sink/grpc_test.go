package sink

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/stellar/go-stellar-sdk/xdr"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
	prismpb "github.com/stellar-optics/stellar-prism/proto"
)

// startGRPCSink serves a GRPCSink on a loopback port and returns a client.
func startGRPCSink(t *testing.T) (*GRPCSink, *grpc.Server, prismpb.PrismStreamClient) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := NewGRPCSink()
	server := grpc.NewServer()
	prismpb.RegisterPrismStreamServer(server, s)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return s, server, prismpb.NewPrismStreamClient(conn)
}

// waitForSubscribers blocks until n event subscribers are registered, so a
// test does not emit before the stream handler is listening.
func waitForSubscribers(t *testing.T, s *GRPCSink, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		got := len(s.events)
		s.mu.Unlock()
		if got >= n {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d subscribers", n)
}

func grpcTestEvent(id, contract string, ledger uint32) stream.Record {
	return stream.Record{
		ID:       id,
		Sequence: ledger,
		Time:     time.UnixMilli(1_700_000_000_000).UTC(),
		Kind:     stream.KindEvent,
		Event: &stream.Event{
			Type:       "contract",
			ContractID: contract,
			TopicXDR:   []string{"AAAADwAAAAh0cmFuc2Zlcg=="},
			ValueXDR:   "AAAAAQ==",
		},
	}
}

func TestGRPCSinkStreamsEventsAndFiltersByContract(t *testing.T) {
	t.Parallel()

	s, _, client := startGRPCSink(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	all, err := client.StreamEvents(ctx, &prismpb.EventRequest{})
	if err != nil {
		t.Fatalf("StreamEvents(all): %v", err)
	}
	only, err := client.StreamEvents(ctx, &prismpb.EventRequest{ContractId: "CB"})
	if err != nil {
		t.Fatalf("StreamEvents(CB): %v", err)
	}
	waitForSubscribers(t, s, 2)

	for _, r := range []stream.Record{
		grpcTestEvent("0000000010-0000000001", "CA", 10),
		grpcTestEvent("0000000010-0000000002", "CB", 10),
	} {
		if err := s.Emit(r); err != nil {
			t.Fatalf("Emit: %v", err)
		}
	}

	for _, want := range []string{"0000000010-0000000001", "0000000010-0000000002"} {
		msg, err := all.Recv()
		if err != nil {
			t.Fatalf("all.Recv: %v", err)
		}
		if msg.GetId() != want {
			t.Fatalf("all got id %q, want %q", msg.GetId(), want)
		}
	}

	msg, err := only.Recv()
	if err != nil {
		t.Fatalf("only.Recv: %v", err)
	}
	if msg.GetId() != "0000000010-0000000002" || msg.GetLedger() != 10 ||
		msg.GetClosedAtUnixMs() != 1_700_000_000_000 {
		t.Fatalf("unexpected filtered message: %+v", msg)
	}
	// record_json is the documented `--json --raw` NDJSON line.
	var rec map[string]any
	if err := json.Unmarshal(msg.GetRecordJson(), &rec); err != nil {
		t.Fatalf("record_json is not JSON: %v", err)
	}
	if rec["kind"] != "event" || rec["contract"] != "CB" || rec["valueXdr"] != "AAAAAQ==" {
		t.Fatalf("unexpected record_json: %s", msg.GetRecordJson())
	}
}

// TestGRPCSinkCloseEndsActiveStreams guards the serve shutdown path: closing
// the sink must end every handler so GracefulStop can return while a client
// is still connected.
func TestGRPCSinkMultiContractTopicExpressionAndTypeFilters(t *testing.T) {
	t.Parallel()

	sym := func(t *testing.T, name string) string {
		t.Helper()
		v, err := xdr.NewScVal(xdr.ScValTypeScvSymbol, xdr.ScSymbol(name))
		if err != nil {
			t.Fatal(err)
		}
		enc, err := xdr.MarshalBase64(v)
		if err != nil {
			t.Fatal(err)
		}
		return enc
	}
	topicTransfer := sym(t, "transfer")
	topicOther := sym(t, "other")
	makeRecord := func(id, contract, topic, evType string, value int64) stream.Record {
		v, err := xdr.NewScVal(xdr.ScValTypeScvI128, xdr.Int128Parts{Lo: xdr.Uint64(value)})
		if err != nil {
			t.Fatal(err)
		}
		enc, err := xdr.MarshalBase64(v)
		if err != nil {
			t.Fatal(err)
		}
		return stream.Record{
			ID: id, Sequence: 10, Time: time.UnixMilli(1_700_000_000_000).UTC(), Kind: stream.KindEvent,
			Event: &stream.Event{Type: evType, ContractID: contract, TxHash: "tx-" + id, TopicXDR: []string{topic}, ValueXDR: enc},
		}
	}

	s, _, client := startGRPCSink(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	multi, err := client.StreamEvents(ctx, &prismpb.EventRequest{ContractIds: []string{"CA", "CB"}})
	if err != nil {
		t.Fatalf("StreamEvents(multi): %v", err)
	}
	filtered, err := client.StreamEvents(ctx, &prismpb.EventRequest{
		ContractIds:   []string{"CA", "CB"},
		TopicPatterns: []string{"transfer"},
		FilterExpr:    "value > 100",
		EventTypes:    []string{"contract"},
	})
	if err != nil {
		t.Fatalf("StreamEvents(filtered): %v", err)
	}
	legacy, err := client.StreamEvents(ctx, &prismpb.EventRequest{ContractId: "CB"})
	if err != nil {
		t.Fatalf("StreamEvents(legacy): %v", err)
	}
	waitForSubscribers(t, s, 3)

	records := []stream.Record{
		makeRecord("0000000010-0000000001", "CA", topicTransfer, "contract", 150),
		makeRecord("0000000010-0000000002", "CB", topicTransfer, "contract", 50),
		makeRecord("0000000010-0000000003", "CB", topicOther, "contract", 150),
		makeRecord("0000000010-0000000004", "CA", topicTransfer, "system", 150),
		makeRecord("0000000010-0000000005", "CC", topicTransfer, "contract", 150),
	}
	for _, r := range records {
		if err := s.Emit(r); err != nil {
			t.Fatalf("Emit: %v", err)
		}
	}

	for _, want := range []string{"0000000010-0000000001", "0000000010-0000000002", "0000000010-0000000003"} {
		msg, err := multi.Recv()
		if err != nil {
			t.Fatalf("multi.Recv: %v", err)
		}
		if msg.GetId() != want {
			t.Fatalf("multi got %q, want %q", msg.GetId(), want)
		}
	}
	msg, err := filtered.Recv()
	if err != nil {
		t.Fatalf("filtered.Recv: %v", err)
	}
	if msg.GetId() != "0000000010-0000000001" {
		t.Fatalf("filtered got %q, want the single matching record", msg.GetId())
	}
	if msg.GetContractId() != "CA" || msg.GetTxHash() != "tx-0000000010-0000000001" ||
		msg.GetValueXdr() == "" || len(msg.GetTopicsXdr()) != 1 || msg.GetTopicsXdr()[0] != topicTransfer {
		t.Fatalf("typed response fields missing: %+v", msg)
	}

	legacyMsg, err := legacy.Recv()
	if err != nil {
		t.Fatalf("legacy.Recv: %v", err)
	}
	if legacyMsg.GetId() != "0000000010-0000000002" {
		t.Fatalf("legacy got %q, want CB record", legacyMsg.GetId())
	}
	// The next record for CB is the topic-other record, which the legacy
	// contract_id-only filter still passes (old clients keep working).
	legacyMsg, err = legacy.Recv()
	if err != nil {
		t.Fatalf("legacy.Recv second: %v", err)
	}
	if legacyMsg.GetId() != "0000000010-0000000003" {
		t.Fatalf("legacy second got %q, want CB record", legacyMsg.GetId())
	}
}

func TestGRPCSinkRejectsInvalidFilterBeforeStreaming(t *testing.T) {
	t.Parallel()

	s, _, client := startGRPCSink(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stream, err := client.StreamEvents(ctx, &prismpb.EventRequest{FilterExpr: "value >"})
	if err == nil {
		_, err = stream.Recv()
	}
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid expression error = %v, want InvalidArgument", err)
	}

	stream, err = client.StreamEvents(ctx, &prismpb.EventRequest{TopicPatterns: []string{""}})
	if err == nil {
		_, err = stream.Recv()
	}
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid topic pattern error = %v, want InvalidArgument", err)
	}
	if len(s.events) != 0 {
		t.Fatalf("invalid subscriptions registered %d subscriber(s), want 0", len(s.events))
	}
}

func TestGRPCSinkResumesAfterIDFromReplayHistory(t *testing.T) {
	t.Parallel()

	s, _, client := startGRPCSink(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for _, r := range []stream.Record{
		grpcTestEvent("0000000010-0000000001", "CA", 10),
		grpcTestEvent("0000000010-0000000002", "CA", 10),
		grpcTestEvent("0000000010-0000000003", "CA", 10),
	} {
		if err := s.Emit(r); err != nil {
			t.Fatalf("Emit: %v", err)
		}
	}

	resumed, err := client.StreamEvents(ctx, &prismpb.EventRequest{AfterId: "0000000010-0000000002"})
	if err != nil {
		t.Fatalf("StreamEvents(after_id): %v", err)
	}
	waitForSubscribers(t, s, 1)

	msg, err := resumed.Recv()
	if err != nil {
		t.Fatalf("resumed.Recv: %v", err)
	}
	if msg.GetId() != "0000000010-0000000003" {
		t.Fatalf("resumed got %q, want the record after after_id", msg.GetId())
	}
	if err := s.Emit(grpcTestEvent("0000000010-0000000004", "CA", 10)); err != nil {
		t.Fatalf("Emit live: %v", err)
	}
	msg, err = resumed.Recv()
	if err != nil {
		t.Fatalf("resumed live Recv: %v", err)
	}
	if msg.GetId() != "0000000010-0000000004" {
		t.Fatalf("resumed live got %q", msg.GetId())
	}

	unknown, err := client.StreamEvents(ctx, &prismpb.EventRequest{AfterId: "missing"})
	if err == nil {
		_, err = unknown.Recv()
	}
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("unknown after_id error = %v, want FailedPrecondition", err)
	}
}

func TestGRPCAuthInterceptor(t *testing.T) {
	t.Parallel()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := NewGRPCSink()
	rejections := 0
	server := grpc.NewServer(
		grpc.ChainUnaryInterceptor(BearerAuthUnaryInterceptor("s3cret", func() { rejections++ })),
		grpc.ChainStreamInterceptor(BearerAuthStreamInterceptor("s3cret", func() { rejections++ })),
	)
	prismpb.RegisterPrismStreamServer(server, s)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client := prismpb.NewPrismStreamClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	bad, err := client.StreamEvents(ctx, &prismpb.EventRequest{})
	if err == nil {
		_, err = bad.Recv()
	}
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("no token error = %v, want Unauthenticated", err)
	}
	if rejections != 1 {
		t.Fatalf("rejections = %d, want 1", rejections)
	}

	authCtx := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer s3cret")
	good, err := client.StreamEvents(authCtx, &prismpb.EventRequest{})
	if err != nil {
		t.Fatalf("valid token StreamEvents: %v", err)
	}
	waitForSubscribers(t, s, 1)
	if err := s.Emit(grpcTestEvent("0000000010-0000000001", "CA", 10)); err != nil {
		t.Fatalf("Emit: %v", err)
	}
	msg, err := good.Recv()
	if err != nil {
		t.Fatalf("valid token Recv: %v", err)
	}
	if msg.GetId() != "0000000010-0000000001" {
		t.Fatalf("unexpected record %q", msg.GetId())
	}
}

func TestGRPCSinkCloseEndsActiveStreams(t *testing.T) {
	t.Parallel()

	s, server, client := startGRPCSink(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	events, err := client.StreamEvents(ctx, &prismpb.EventRequest{})
	if err != nil {
		t.Fatalf("StreamEvents: %v", err)
	}
	waitForSubscribers(t, s, 1)

	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := events.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("Recv after Close = %v, want io.EOF", err)
	}

	stopped := make(chan struct{})
	go func() {
		server.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("GracefulStop did not return after the sink was closed")
	}
}

func TestGRPCSinkReplaysFromLedger(t *testing.T) {
	t.Parallel()

	s, _, client := startGRPCSink(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for _, r := range []stream.Record{
		grpcTestEvent("0000000010-0000000001", "CA", 10),
		grpcTestEvent("0000000011-0000000001", "CA", 11),
		grpcTestEvent("0000000012-0000000001", "CA", 12),
	} {
		if err := s.Emit(r); err != nil {
			t.Fatalf("Emit: %v", err)
		}
	}

	// from_ledger inside the buffer replays from that ledger onwards.
	replayed, err := client.StreamEvents(ctx, &prismpb.EventRequest{FromLedger: 11})
	if err != nil {
		t.Fatalf("StreamEvents(from_ledger): %v", err)
	}
	for _, want := range []string{"0000000011-0000000001", "0000000012-0000000001"} {
		msg, err := replayed.Recv()
		if err != nil {
			t.Fatalf("Recv: %v", err)
		}
		if msg.GetId() != want {
			t.Fatalf("replayed %q, want %q", msg.GetId(), want)
		}
	}

	// from_ledger older than the buffer is rejected and names the oldest ledger.
	tooOld, err := client.StreamEvents(ctx, &prismpb.EventRequest{FromLedger: 5})
	if err == nil {
		_, err = tooOld.Recv()
	}
	if status.Code(err) != codes.OutOfRange {
		t.Fatalf("old from_ledger error = %v, want OutOfRange", err)
	}
	if !strings.Contains(err.Error(), "oldest buffered ledger 10") {
		t.Fatalf("OutOfRange message %q does not name the oldest ledger", err.Error())
	}

	// from_ledger newer than everything buffered replays nothing and goes live.
	live, err := client.StreamEvents(ctx, &prismpb.EventRequest{FromLedger: 20})
	if err != nil {
		t.Fatalf("StreamEvents(future from_ledger): %v", err)
	}
	waitForSubscribers(t, s, 2)
	if err := s.Emit(grpcTestEvent("0000000020-0000000001", "CA", 20)); err != nil {
		t.Fatalf("Emit live: %v", err)
	}
	msg, err := live.Recv()
	if err != nil {
		t.Fatalf("live Recv: %v", err)
	}
	if msg.GetId() != "0000000020-0000000001" {
		t.Fatalf("live got %q, want the first record at or after from_ledger", msg.GetId())
	}

	// after_id takes precedence over from_ledger.
	both, err := client.StreamEvents(ctx, &prismpb.EventRequest{AfterId: "0000000011-0000000001", FromLedger: 5})
	if err != nil {
		t.Fatalf("StreamEvents(after_id+from_ledger): %v", err)
	}
	msg, err = both.Recv()
	if err != nil {
		t.Fatalf("both.Recv: %v", err)
	}
	if msg.GetId() != "0000000012-0000000001" {
		t.Fatalf("after_id+from_ledger got %q, want the record after after_id", msg.GetId())
	}
}

func TestGRPCSinkStreamLedgersReplaysFromLedger(t *testing.T) {
	t.Parallel()

	s, _, client := startGRPCSink(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for seq := uint32(1); seq <= 10; seq++ {
		if err := s.Emit(grpcTestLedger(seq)); err != nil {
			t.Fatalf("Emit ledger %d: %v", seq, err)
		}
	}

	replayed, err := client.StreamLedgers(ctx, &prismpb.LedgerRequest{FromLedger: 5})
	if err != nil {
		t.Fatalf("StreamLedgers(from_ledger): %v", err)
	}
	for want := uint32(5); want <= 10; want++ {
		msg, err := replayed.Recv()
		if err != nil {
			t.Fatalf("Recv ledger %d: %v", want, err)
		}
		if msg.GetLedger() != want {
			t.Fatalf("replayed ledger %d, want %d", msg.GetLedger(), want)
		}
	}
	if err := s.Emit(grpcTestLedger(11)); err != nil {
		t.Fatalf("Emit live: %v", err)
	}
	msg, err := replayed.Recv()
	if err != nil {
		t.Fatalf("live Recv: %v", err)
	}
	if msg.GetLedger() != 11 {
		t.Fatalf("live ledger %d, want 11 exactly once after the replay", msg.GetLedger())
	}

	// Age ledger 1 out of the ring: from_ledger below the oldest buffered ledger fails.
	for seq := uint32(12); seq < 12+grpcReplayCapacity; seq++ {
		if err := s.Emit(grpcTestLedger(seq)); err != nil {
			t.Fatalf("Emit ledger %d: %v", seq, err)
		}
	}
	tooOld, err := client.StreamLedgers(ctx, &prismpb.LedgerRequest{FromLedger: 1})
	if err == nil {
		_, err = tooOld.Recv()
	}
	if status.Code(err) != codes.OutOfRange {
		t.Fatalf("aged-out from_ledger error = %v, want OutOfRange", err)
	}
	oldest := 12
	if !strings.Contains(err.Error(), fmt.Sprintf("oldest buffered ledger %d", oldest)) {
		t.Fatalf("OutOfRange message %q does not name oldest ledger %d", err.Error(), oldest)
	}
}

func TestGRPCSinkReplayHasNoDuplicatesUnderConcurrentEmit(t *testing.T) {
	t.Parallel()

	s, _, client := startGRPCSink(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const total = 300
	for seq := uint32(1); seq <= 50; seq++ {
		if err := s.Emit(grpcTestLedger(seq)); err != nil {
			t.Fatalf("Emit: %v", err)
		}
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for seq := uint32(51); seq <= total; seq++ {
			_ = s.Emit(grpcTestLedger(seq))
		}
	}()
	sub, err := client.StreamLedgers(ctx, &prismpb.LedgerRequest{FromLedger: 1})
	if err != nil {
		t.Fatalf("StreamLedgers: %v", err)
	}
	next := uint32(1)
	for next <= total {
		msg, err := sub.Recv()
		if err != nil {
			t.Fatalf("Recv at %d: %v", next, err)
		}
		if msg.GetLedger() != next {
			t.Fatalf("got ledger %d, want %d (gap or duplicate at the replay/live seam)", msg.GetLedger(), next)
		}
		next++
	}
	<-done
}

func grpcTestLedger(seq uint32) stream.Record {
	return stream.Record{
		ID:       fmt.Sprintf("ledger-%010d", seq),
		Sequence: seq,
		Time:     time.UnixMilli(1_700_000_000_000).UTC(),
		Kind:     stream.KindLedger,
	}
}
