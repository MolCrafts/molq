package client

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MolCrafts/molq/protocol"
)

func helloResponse(id any) map[string]any {
	return map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{"registry_id": "test-registry"}}
}

func TestMutationDisconnectIsUnknownAndNeverResent(t *testing.T) {
	var mutations atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request map[string]any
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
			return
		}
		if request["method"] == "molq.hello" {
			_ = json.NewEncoder(w).Encode(helloResponse(request["id"]))
			return
		}
		mutations.Add(1)
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		_ = conn.Close()
	}))
	defer server.Close()
	wire := New(Options{Endpoint: server.URL, Timeout: time.Second})
	defer wire.Close()
	_, err := wire.Call("jobs.submit", map[string]any{})
	failure, ok := err.(*protocol.Error)
	if !ok || failure.Kind != "OUTCOME_UNKNOWN" || failure.Outcome != "unknown" || mutations.Load() != 1 {
		t.Fatalf("mutations=%d err=%v", mutations.Load(), err)
	}
}

// Over HTTP one bad answer says nothing about the next request.
func TestOneBadHTTPAnswerDoesNotEndTheWire(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request map[string]any
		_ = json.NewDecoder(r.Body).Decode(&request)
		if request["method"] == "molq.hello" {
			_ = json.NewEncoder(w).Encode(helloResponse(request["id"]))
			return
		}
		if calls++; calls == 1 {
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte("<html>upstream restarting</html>"))
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": request["id"], "result": true})
	}))
	defer server.Close()
	wire := New(Options{Endpoint: server.URL})
	defer wire.Close()
	_, err := wire.Call("clusters.list", nil)
	failure, ok := err.(*protocol.Error)
	if !ok || failure.Kind != "RUNTIME_UNAVAILABLE" || !strings.Contains(failure.Context["detail"].(string), "502 Bad Gateway") {
		t.Fatalf("%#v", err)
	}
	if result, err := wire.Call("clusters.list", nil); err != nil || result != true || wire.Closed() {
		t.Fatalf("%v, %v", result, err)
	}
}

func TestConnectionErrorsSayWhy(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	server.Close()
	for _, options := range []Options{{Endpoint: server.URL}, {Executable: "/no/such/molq"}, {Executable: "true"}} {
		wire := New(options)
		_, err := wire.Call("clusters.list", nil)
		failure, ok := err.(*protocol.Error)
		if !ok || failure.Kind != "RUNTIME_UNAVAILABLE" || stringOf(failure.Context["detail"]) == "" {
			t.Errorf("%+v: %#v", options, err)
		}
		if (options.Endpoint == "" && options.Executable == "true") != wire.Closed() {
			t.Errorf("%+v: closed = %v", options, wire.Closed())
		}
		_ = wire.Close()
	}
}

func stringOf(value any) string { text, _ := value.(string); return text }

// Whole numbers of a site's own configuration are not molq's to round.
func TestLargeIntegersKeepTheirDigits(t *testing.T) {
	const large = "9007199254740993"
	var sent string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), "molq.hello") {
			_ = json.NewEncoder(w).Encode(helloResponse(1))
			return
		}
		sent = string(body)
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":2,"result":{"config":{"id":` + large + `}}}`))
	}))
	defer server.Close()
	wire := New(Options{Endpoint: server.URL})
	defer wire.Close()
	result, err := wire.Call("clusters.get", map[string]any{"id": json.Number(large)})
	if err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(result)
	if !strings.Contains(string(encoded), large) || !strings.Contains(sent, large) {
		t.Fatalf("sent %s, got %s", sent, encoded)
	}
}

func TestACallMayTakeAsLongAsItAsksFor(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request map[string]any
		_ = json.NewDecoder(r.Body).Decode(&request)
		if request["method"] == "molq.hello" {
			_ = json.NewEncoder(w).Encode(helloResponse(request["id"]))
			return
		}
		time.Sleep(300 * time.Millisecond)
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": request["id"], "result": true})
	}))
	defer server.Close()
	wire := New(Options{Endpoint: server.URL, Timeout: 150 * time.Millisecond})
	defer wire.Close()
	if _, err := wire.Call("files.transfer", map[string]any{"timeout_seconds": 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := wire.Call("files.transfer", nil); err == nil {
		t.Fatal("the limit of the wire was ignored")
	}
}

func TestSessionGateHonorsQueuedDeadline(t *testing.T) {
	wire := New(Options{Timeout: time.Second})
	wire.gate <- struct{}{}
	defer func() { <-wire.gate }()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := wire.CallContext(ctx, "jobs.submit", nil)
	failure, ok := err.(*protocol.Error)
	if !ok || failure.Kind != "RUNTIME_UNAVAILABLE" || failure.Outcome != "not_applied" || time.Since(start) > time.Second {
		t.Fatal(err)
	}
}

func TestReadFrameAllowsExactLimitAndRejectsOverflow(t *testing.T) {
	for _, size := range []int{maxFrame, maxFrame + 1} {
		wire := New(Options{})
		wire.out = bufio.NewReader(strings.NewReader(strings.Repeat("x", size) + "\n"))
		frame, err := wire.readFrame()
		if size == maxFrame && (err != nil || len(frame) != maxFrame) {
			t.Fatalf("size=%d err=%v", len(frame), err)
		}
		if size > maxFrame && err == nil {
			t.Fatal("accepted oversized response")
		}
	}
}

func TestStructuredStartupErrorIsPreserved(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": nil, "error": map[string]any{
			"code": -32000, "data": protocol.Fail("STATE_SCHEMA_INCOMPATIBLE", "Damaged registry", nil).Data(),
		}})
	}))
	defer server.Close()
	wire := New(Options{Endpoint: server.URL})
	defer wire.Close()
	_, err := wire.Call("clusters.list", nil)
	if failure, ok := err.(*protocol.Error); !ok || failure.Kind != "STATE_SCHEMA_INCOMPATIBLE" {
		t.Fatal(err)
	}
}
