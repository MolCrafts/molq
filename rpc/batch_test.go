package rpc

import (
	"io"
	"net"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/MolCrafts/molq/serve"
)

func request(id any, method string, params map[string]any) map[string]any {
	return map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params}
}

func failureOf(t *testing.T, response any) map[string]any {
	t.Helper()
	body, _ := response.(map[string]any)["error"].(map[string]any)
	if body == nil {
		t.Fatalf("no error in %.300v", response)
	}
	return body["data"].(map[string]any)
}

// longPreset stores a preset whose answer takes size bytes.
func longPreset(t *testing.T, service *serve.Service, key string, size int) {
	t.Helper()
	env := map[string]any{}
	for i := range size / 1000 {
		env["A"+strings.Repeat("B", i%50)+strings.Repeat("C", i/50)] = strings.Repeat("x", 1000)
	}
	if _, err := service.Call("presets.set", map[string]any{"key": key, "value": map[string]any{"env": env}}); err != nil {
		t.Fatal(err)
	}
}

func TestBatchKeepsShortAnswersAndEveryID(t *testing.T) {
	service := open(t)
	longPreset(t, service, "long", 300000)
	items := []any{request(int64(1), "config.set", map[string]any{"key": "gpu_budget", "value": int64(3)})}
	for id := int64(2); id < 8; id++ {
		items = append(items, request(id, "presets.get", map[string]any{"key": "long"}))
	}
	items = append(items, request("last", "config.get", map[string]any{"key": "gpu_budget"}))
	responses := Dispatch(service, items, false).([]any)
	if encoded, _ := marshal(responses); len(encoded) > maxFrame || len(responses) != len(items) {
		t.Fatalf("%d responses in %d bytes", len(responses), len(encoded))
	}
	full := 0
	for i, response := range responses {
		body := response.(map[string]any)
		if body["id"] != items[i].(map[string]any)["id"] {
			t.Fatalf("response %d has the ID %v", i, body["id"])
		}
		if body["result"] != nil {
			full++
		} else if failure := failureOf(t, body); failure["kind"] != "PARTIAL_FAILURE" || failure["outcome"] != "not_applied" || failure["context"].(map[string]any)["method"] != "presets.get" {
			t.Fatalf("failure = %v", failure)
		}
	}
	if full != 5 || responses[0].(map[string]any)["result"] == nil || responses[7].(map[string]any)["result"] == nil {
		t.Fatalf("%d answers arrived", full)
	}
}

func TestOversizedMutationAnswerIsUnknown(t *testing.T) {
	service := open(t)
	env := map[string]any{"A": strings.Repeat("\x01", 200000)} // Six times as long in JSON.
	response := Dispatch(service, request(int64(4), "presets.set", map[string]any{"key": "p", "value": map[string]any{"env": env}}), false)
	if failure := failureOf(t, response); failure["outcome"] != "unknown" || response.(map[string]any)["id"] != int64(4) {
		t.Fatalf("response = %v", response)
	}
	response = Dispatch(service, request(int64(5), "presets.get", map[string]any{"key": "p"}), false)
	if failure := failureOf(t, response); failure["outcome"] != "not_applied" {
		t.Fatalf("response = %v", response)
	}
}

func TestBatchRefusesWhatCannotBePartOfIt(t *testing.T) {
	service := open(t)
	hello := request(int64(1), "molq.hello", map[string]any{})
	responses := Dispatch(service, []any{
		[]any{hello, hello}, request("s", "events.subscribe", map[string]any{}), hello, request(strings.Repeat("i", 5000), "molq.hello", map[string]any{}),
	}, true).([]any)
	if len(responses) != 4 || responses[2].(map[string]any)["result"] == nil {
		t.Fatalf("responses = %v", responses)
	}
	for i, kind := range map[int]string{0: "INVALID_INPUT", 1: "RPC_CHANNEL_UNSUPPORTED", 3: "INVALID_INPUT"} {
		if failure := failureOf(t, responses[i]); failure["kind"] != kind {
			t.Fatalf("item %d: %v", i, failure)
		}
	}
	if responses[1].(map[string]any)["id"] != "s" {
		t.Fatal("the refused subscription lost its ID")
	}
	if got := Dispatch(service, []any{map[string]any{"jsonrpc": "2.0", "method": "molq.hello"}}, true); got != nil {
		t.Fatalf("notifications were answered: %v", got)
	}
}

func TestUpgradeIsReadWithoutCase(t *testing.T) {
	handler, err := Handler(open(t), "0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	defer server.Close()
	for _, word := range []string{"websocket", "WebSocket"} {
		conn, err := net.Dial("tcp", server.Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.WriteString(conn, "GET /rpc HTTP/1.1\r\nHost: "+server.Listener.Addr().String()+"\r\nConnection: Upgrade\r\nUpgrade: "+word+
			"\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n")
		head := make([]byte, 12)
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		if _, err := io.ReadFull(conn, head); err != nil || string(head) != "HTTP/1.1 101" {
			t.Errorf("%s: %q %v", word, head, err)
		}
		conn.Close()
	}
}
