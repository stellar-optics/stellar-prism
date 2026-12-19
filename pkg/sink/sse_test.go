package sink

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

func broadcastRecord(id, contract, topic string) stream.Record {
	return stream.Record{Kind: stream.KindEvent, ID: id, Sequence: 10, Event: &stream.Event{ContractID: contract, TopicXDR: []string{topic}}}
}
func readSSEFrame(t *testing.T, r *bufio.Reader) string {
	t.Helper()
	var b strings.Builder
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		b.WriteString(line)
		if line == "\n" {
			return b.String()
		}
	}
}
func openSSE(t *testing.T, url, last string) (*http.Response, *bufio.Reader) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url+"/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Last-Event-ID", last)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp, bufio.NewReader(resp.Body)
}
func TestSSELiveReplayAndKeepalive(t *testing.T) {
	s := NewSSE()
	s.pingInterval = 10 * time.Millisecond
	server := httptest.NewServer(s)
	defer server.Close()
	defer s.Close()
	for _, id := range []string{"0001", "0002", "0003"} {
		if err := s.Emit(broadcastRecord(id, "C", "T")); err != nil {
			t.Fatal(err)
		}
	}
	resp, replay := openSSE(t, server.URL, "0001")
	if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("bad response %+v", resp)
	}
	readSSEFrame(t, replay)
	for _, id := range []string{"0002", "0003"} {
		if got := readSSEFrame(t, replay); !strings.Contains(got, "id: "+id+"\n") || !strings.Contains(got, `"kind":"event"`) {
			t.Fatal(got)
		}
	}
	liveResp, live := openSSE(t, server.URL, "")
	defer liveResp.Body.Close()
	readSSEFrame(t, live)
	if err := s.Emit(broadcastRecord("0004", "C", "T")); err != nil {
		t.Fatal(err)
	}
	for _, r := range []*bufio.Reader{replay, live} {
		for {
			got := readSSEFrame(t, r)
			if strings.HasPrefix(got, ": ping") {
				continue
			}
			if !strings.Contains(got, "id: 0004\n") {
				t.Fatal(got)
			}
			break
		}
	}
	if got := readSSEFrame(t, live); got != ": ping\n\n" {
		t.Fatalf("missing ping %q", got)
	}
	_ = resp.Body.Close()
}
func TestSSERejectExpiredIDAndUnsafeID(t *testing.T) {
	s := NewSSE()
	s.hub.capacity = 2
	for _, id := range []string{"1", "2", "3"} {
		if err := s.Emit(broadcastRecord(id, "C", "T")); err != nil {
			t.Fatal(err)
		}
	}
	for _, last := range []string{"1", "unknown"} {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/events", nil)
		r.Header.Set("Last-Event-ID", last)
		s.ServeHTTP(w, r)
		if w.Code != http.StatusConflict {
			t.Fatalf("got status %d", w.Code)
		}
	}
	if err := s.Emit(broadcastRecord("1\ndata: injection", "C", "T")); err == nil {
		t.Fatal("unsafe id accepted")
	}
	_ = s.Close()
	if err := s.Emit(broadcastRecord("4", "C", "T")); err == nil {
		t.Fatal("emit after close")
	}
}
func TestBroadcastSlowClientDisconnectAndReplay(t *testing.T) {
	h := newBroadcastHub(128)
	c, err := h.subscribe("", nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 65; i++ {
		if err := h.emit(broadcastRecord(fmt.Sprintf("%04d", i), "C", "T")); err != nil {
			t.Fatal(err)
		}
	}
	if len(h.clients) != 0 {
		t.Fatal("slow client retained")
	}
	count := 0
	for range c.queue {
		count++
	}
	if count != 64 {
		t.Fatalf("queued %d", count)
	}
	resumed, err := h.subscribe("0063", nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := <-resumed.queue; got.id != "0064" {
		t.Fatal(got.id)
	}
	h.remove(resumed)
	if len(h.clients) != 0 {
		t.Fatal("client not cleaned up")
	}
}
func readSSEFrameErr(r *bufio.Reader) (string, error) {
	var b strings.Builder
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return b.String(), err
		}
		b.WriteString(line)
		if line == "\n" {
			return b.String(), nil
		}
	}
}

func TestSSEConcurrentClientsFiltersBroadcastAndHeartbeat(t *testing.T) {
	s := NewSseServerSink()
	s.SetPingInterval(10 * time.Millisecond)
	server := httptest.NewServer(s)
	defer server.Close()
	defer s.Close()

	type client struct {
		ids   chan string
		pings chan struct{}
	}
	open := func(query string) (*client, context.CancelFunc) {
		t.Helper()
		ctx, cancel := context.WithCancel(context.Background())
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/events?"+query, nil)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req) //nolint:bodyclose // closed by the test cleanup registered below
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusOK {
			cancel()
			_ = resp.Body.Close()
			t.Fatalf("status = %d", resp.StatusCode)
		}
		c := &client{ids: make(chan string, 16), pings: make(chan struct{}, 16)}
		go func() {
			defer resp.Body.Close()
			r := bufio.NewReader(resp.Body)
			for {
				frame, err := readSSEFrameErr(r)
				if err != nil {
					return
				}
				if strings.HasPrefix(frame, ": ping") {
					select {
					case c.pings <- struct{}{}:
					default:
					}
					continue
				}
				for _, line := range strings.Split(frame, "\n") {
					if strings.HasPrefix(line, "id: ") {
						c.ids <- strings.TrimPrefix(line, "id: ")
						break
					}
				}
			}
		}()
		return c, cancel
	}

	contractOnly, cancelA := open("contract=CA")
	defer cancelA()
	combined, cancelB := open("contract=CA&topic=TA")
	defer cancelB()
	topicOnly, cancelC := open("topic=TA")
	defer cancelC()

	// Let all three handlers subscribe before broadcasting.
	time.Sleep(50 * time.Millisecond)

	for _, r := range []stream.Record{
		broadcastRecord("1", "CA", "TA"),
		broadcastRecord("2", "CA", "TB"),
		broadcastRecord("3", "CB", "TA"),
	} {
		if err := s.Emit(r); err != nil {
			t.Fatal(err)
		}
	}

	collect := func(c *client) []string {
		var got []string
		timeout := time.After(500 * time.Millisecond)
		for {
			select {
			case id := <-c.ids:
				got = append(got, id)
			case <-timeout:
				return got
			}
		}
	}

	if got := collect(contractOnly); strings.Join(got, ",") != "1,2" {
		t.Fatalf("contract filter = %v, want [1 2]", got)
	}
	if got := collect(combined); strings.Join(got, ",") != "1" {
		t.Fatalf("combined filter = %v, want [1]", got)
	}
	if got := collect(topicOnly); strings.Join(got, ",") != "1,3" {
		t.Fatalf("topic filter = %v, want [1 3]", got)
	}

	for name, c := range map[string]*client{"contract": contractOnly, "combined": combined, "topic": topicOnly} {
		select {
		case <-c.pings:
		case <-time.After(500 * time.Millisecond):
			t.Fatalf("%s client received no heartbeat", name)
		}
	}
}

func TestSSEFilteredReplay(t *testing.T) {
	s := NewSseServerSink()
	server := httptest.NewServer(s)
	defer server.Close()
	defer s.Close()
	for _, r := range []stream.Record{
		broadcastRecord("1", "CA", "TA"),
		broadcastRecord("2", "CB", "TA"),
		broadcastRecord("3", "CA", "TB"),
	} {
		if err := s.Emit(r); err != nil {
			t.Fatal(err)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/events?contract=CA", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Last-Event-ID", "1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	r := bufio.NewReader(resp.Body)
	if got := readSSEFrame(t, r); !strings.Contains(got, ": connected") {
		t.Fatalf("first frame = %q", got)
	}
	if got := readSSEFrame(t, r); !strings.Contains(got, "id: 3\n") {
		t.Fatalf("filtered replay = %q, want id 3", got)
	}
}

func TestSSEAuthRequiresBearerToken(t *testing.T) {
	s := NewSSE()
	rejections := 0
	s.SetAuth("s3cret", func() { rejections++ })
	server := httptest.NewServer(s)
	defer server.Close()
	defer s.Close()

	for _, auth := range []string{"", "Bearer wrong", "Basic s3cret"} {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/events", nil)
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		resp, err := http.DefaultClient.Do(req) //nolint:bodyclose // closed by the test cleanup registered below
		if err != nil {
			cancel()
			t.Fatalf("request with Authorization %q: %v", auth, err)
		}
		_ = resp.Body.Close()
		cancel()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("Authorization %q: status = %d, want 401", auth, resp.StatusCode)
		}
	}
	if rejections != 3 {
		t.Fatalf("rejections = %d, want 3", rejections)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/events", nil)
	req.Header.Set("Authorization", "Bearer s3cret")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("valid token request: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("valid token status = %d, want 200", resp.StatusCode)
	}
	_ = resp.Body.Close()
}

func TestSSEDisconnectCleansRegistry(t *testing.T) {
	s := NewSSE()
	server := httptest.NewServer(s)
	defer server.Close()
	defer s.Close()
	resp, r := openSSE(t, server.URL, "")
	readSSEFrame(t, r)
	_ = resp.Body.Close()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		s.hub.mu.Lock()
		count := len(s.hub.clients)
		s.hub.mu.Unlock()
		if count == 0 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("disconnected client retained")
}
