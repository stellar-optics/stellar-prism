package rpc_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"

	"github.com/stellar-optics/stellar-prism/pkg/rpc"
)

func TestSDKClientGetEventsBatchUsesSingleJSONRPCBatchHTTPRequest(t *testing.T) {
	t.Parallel()

	var httpCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpCalls.Add(1)
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		var reqs []struct {
			JSONRPC string                    `json:"jsonrpc"`
			ID      int                       `json:"id"`
			Method  string                    `json:"method"`
			Params  protocol.GetEventsRequest `json:"params"`
		}
		if err := json.Unmarshal(body, &reqs); err != nil {
			http.Error(w, "expected JSON-RPC batch array", http.StatusBadRequest)
			return
		}
		if len(reqs) != 3 {
			http.Error(w, "expected 3 batched requests", http.StatusBadRequest)
			return
		}
		// Return responses in reverse order to verify ID-based reordering.
		type batchResp struct {
			JSONRPC string                     `json:"jsonrpc"`
			ID      int                        `json:"id"`
			Result  protocol.GetEventsResponse `json:"result"`
		}
		resps := make([]batchResp, len(reqs))
		for i, req := range reqs {
			resps[len(reqs)-1-i] = batchResp{
				JSONRPC: "2.0",
				ID:      req.ID,
				Result: protocol.GetEventsResponse{
					LatestLedger: 100 + uint32(req.ID),
					OldestLedger: 50,
				},
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resps)
	}))
	defer srv.Close()

	client := rpc.New(srv.URL, 5*time.Second)
	defer func() { _ = client.Close() }()

	resps, err := client.GetEventsBatch(context.Background(), []protocol.GetEventsRequest{
		{StartLedger: 60},
		{StartLedger: 61},
		{StartLedger: 62},
	})
	if err != nil {
		t.Fatalf("GetEventsBatch() error = %v", err)
	}
	if got := httpCalls.Load(); got != 1 {
		t.Fatalf("HTTP requests = %d, want 1 single JSON-RPC batch POST", got)
	}
	if len(resps) != 3 {
		t.Fatalf("len(resps) = %d, want 3", len(resps))
	}
	for i, resp := range resps {
		want := uint32(101 + i)
		if resp.LatestLedger != want {
			t.Errorf("resps[%d].LatestLedger = %d, want %d", i, resp.LatestLedger, want)
		}
	}
}

func TestSDKClientGetEventsBatchPartialFailureSemantics(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		type rpcErr struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		}
		type batchResp struct {
			JSONRPC string                      `json:"jsonrpc"`
			ID      int                         `json:"id"`
			Result  *protocol.GetEventsResponse `json:"result,omitempty"`
			Error   *rpcErr                     `json:"error,omitempty"`
		}
		resps := []batchResp{
			{JSONRPC: "2.0", ID: 1, Result: &protocol.GetEventsResponse{LatestLedger: 101}},
			{JSONRPC: "2.0", ID: 2, Error: &rpcErr{Code: -32602, Message: "invalid filter"}},
			{JSONRPC: "2.0", ID: 3, Result: &protocol.GetEventsResponse{LatestLedger: 103}},
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resps)
	}))
	defer srv.Close()

	client := rpc.New(srv.URL, 5*time.Second)
	defer func() { _ = client.Close() }()

	resps, err := client.GetEventsBatch(context.Background(), []protocol.GetEventsRequest{
		{StartLedger: 60},
		{StartLedger: 61},
		{StartLedger: 62},
	})
	if err == nil || !strings.Contains(err.Error(), "invalid filter") {
		t.Fatalf("GetEventsBatch() error = %v, want invalid filter error", err)
	}
	if len(resps) != 1 || resps[0].LatestLedger != 101 {
		t.Fatalf("partial responses = %+v, want 1 response gathered before failure", resps)
	}
}

func TestSDKClientGetEventsBatchFallsBackWhenServerRejectsBatch(t *testing.T) {
	t.Parallel()

	var httpCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpCalls.Add(1)
		body, _ := io.ReadAll(r.Body)
		trimmed := strings.TrimSpace(string(body))
		if strings.HasPrefix(trimmed, "[") {
			// Simulate a server that does not support JSON-RPC batch arrays.
			http.Error(w, "batch requests not supported", http.StatusBadRequest)
			return
		}
		var single struct {
			ID any `json:"id"`
		}
		_ = json.Unmarshal(body, &single)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      single.ID,
			"result":  protocol.GetEventsResponse{LatestLedger: 200, OldestLedger: 100},
		})
	}))
	defer srv.Close()

	client := rpc.New(srv.URL, 5*time.Second)
	defer func() { _ = client.Close() }()

	resps, err := client.GetEventsBatch(context.Background(), []protocol.GetEventsRequest{
		{StartLedger: 110},
		{StartLedger: 120},
	})
	if err != nil {
		t.Fatalf("GetEventsBatch() fallback error = %v", err)
	}
	if len(resps) != 2 {
		t.Fatalf("len(resps) = %d, want 2", len(resps))
	}
	// 1 rejected batch POST + 2 sequential fallback POSTs.
	if got := httpCalls.Load(); got != 3 {
		t.Errorf("HTTP requests = %d, want 3 (1 rejected batch + 2 sequential fallback)", got)
	}
}
