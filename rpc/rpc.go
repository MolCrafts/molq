// Package rpc frames stdio and HTTP calls onto the serve process.
package rpc

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"sync"

	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/serve"
)

const maxFrame = 1048576

// maxID keeps the errors of a full batch, each with its ID, below the frame.
const maxID = 1024

// Dispatch validates one envelope or a batch and executes it.
func Dispatch(service *serve.Service, payload any, streaming bool) any {
	if items, ok := payload.([]any); ok {
		if len(items) == 0 || len(items) > 128 {
			return errorResponse(nil, protocol.Fail("INVALID_INPUT", "Batch size must be 1..128", nil), -32600)
		}
		return batch(service, items, streaming)
	}
	if response := single(service, payload, streaming); response != nil {
		return response
	}
	return nil // Not a nil map in an interface.
}

// single answers one request, or returns nil for a notification.
func single(service *serve.Service, payload any, streaming bool) map[string]any {
	request, ok := payload.(map[string]any)
	if !ok || request["jsonrpc"] != "2.0" || !isString(request["method"]) || !validID(request) {
		return errorResponse(nil, protocol.Fail("INVALID_INPUT", "Invalid JSON-RPC envelope", nil), -32600)
	}
	method := request["method"].(string)
	_, hasID := request["id"]
	if !hasID && protocol.Current().IsMutation(method) {
		return nil
	}
	params, present := request["params"]
	if !present {
		params = map[string]any{}
	}
	object, ok := params.(map[string]any)
	if !ok {
		if !hasID {
			return nil
		}
		return errorResponse(request["id"], protocol.Fail("INVALID_INPUT", "Named RPC params must be an object", nil), -32602)
	}
	if method == "events.subscribe" && !streaming {
		if !hasID {
			return nil
		}
		return errorResponse(request["id"], protocol.Fail("RPC_CHANNEL_UNSUPPORTED", "Subscriptions require stdio or WebSocket", nil), -32000)
	}
	result, err := service.Call(method, object)
	if err != nil {
		if !hasID {
			return nil
		}
		failure := serve.Failure(err)
		return bounded(method, errorResponse(request["id"], failure, codeFor(failure)))
	}
	if !hasID {
		return nil
	}
	return bounded(method, map[string]any{"jsonrpc": "2.0", "id": request["id"], "result": result})
}

// Stdio serves newline-delimited frames until EOF.
func Stdio(service *serve.Service, in io.Reader, out io.Writer) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var stop func()
	defer func() {
		if stop != nil {
			stop()
		}
	}()
	var writeMu sync.Mutex
	write := func(value any) error {
		encoded, err := marshal(value)
		if err != nil {
			return err
		}
		writeMu.Lock()
		defer writeMu.Unlock()
		_, err = out.Write(append(encoded, '\n'))
		return err
	}
	reader := bufReader{r: bufio.NewReader(in)}
	for {
		frame, err := reader.readLine(maxFrame + 1)
		if err == io.EOF && len(frame) == 0 {
			return nil
		}
		if err != nil && err != io.EOF {
			return err
		}
		payload, decodeErr := decode(frame)
		var response any
		if decodeErr != nil {
			response = errorResponse(nil, serve.Failure(decodeErr), -32700)
		} else {
			response = Dispatch(service, payload, true)
		}
		if response != nil {
			if err := write(response); err != nil {
				return err
			}
			if next := startEvents(ctx, service, response, payload, write); next != nil {
				if stop != nil {
					stop()
				}
				stop = next
			}
		}
		if err == io.EOF {
			return nil
		}
	}
}

func startEvents(ctx context.Context, service *serve.Service, response, payload any, write func(any) error) func() {
	request, ok := payload.(map[string]any)
	if !ok || request["method"] != "events.subscribe" {
		return nil
	}
	body, ok := response.(map[string]any)
	if !ok || body["result"] == nil {
		return nil
	}
	result, _ := body["result"].(map[string]any)
	cursor, _ := result["cursor"].(string)
	updates, stop := service.Listen()
	streamCtx, cancel := context.WithCancel(ctx)
	go func() {
		defer stop()
		defer cancel()
		streamSocket(streamCtx, service, cursor, updates, write)
	}()
	return func() { cancel(); stop() }
}

func decode(frame []byte) (any, error) {
	if len(frame) > maxFrame {
		return nil, protocol.Fail("INVALID_INPUT", "RPC frame exceeds 1 MiB", nil)
	}
	decoder := json.NewDecoder(bytes.NewReader(frame))
	decoder.UseNumber()
	var payload any
	if err := decoder.Decode(&payload); err != nil {
		return nil, protocol.Fail("INVALID_INPUT", "Malformed JSON frame", nil)
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, protocol.Fail("INVALID_INPUT", "Malformed JSON frame", nil)
	}
	return normalize(payload), nil
}

func normalize(value any) any {
	switch item := value.(type) {
	case json.Number:
		if integer, err := item.Int64(); err == nil {
			return integer
		}
		if !strings.ContainsAny(item.String(), ".eE") {
			return item // A float would be another number.
		}
		float, err := item.Float64()
		if err != nil {
			return item.String()
		}
		return float
	case map[string]any:
		for key, child := range item {
			item[key] = normalize(child)
		}
		return item
	case []any:
		for i, child := range item {
			item[i] = normalize(child)
		}
		return item
	default:
		return value
	}
}

func errorResponse(id any, err *protocol.Error, code int) map[string]any {
	return map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"error":   map[string]any{"code": code, "message": err.Error(), "data": err.Data()},
	}
}

func codeFor(failure *protocol.Error) int {
	switch failure.Kind {
	case "METHOD_NOT_FOUND":
		return -32601
	case "INVALID_INPUT":
		return -32602
	default:
		return -32000
	}
}

// bounded replaces an answer that exceeds the frame. The work of a mutation is
// done by then, and its result is lost with the answer.
func bounded(method string, response map[string]any) map[string]any {
	if encoded, err := marshal(response); err == nil && len(encoded) <= maxFrame {
		return response
	}
	return oversized(method, response["id"])
}

func oversized(method string, id any) map[string]any {
	outcome, message := "not_applied", "RPC response exceeds 1 MiB; narrow the query"
	if protocol.Current().IsMutation(method) {
		outcome, message = "unknown", "The answer to this mutation exceeds 1 MiB; ask for the state it left"
	}
	return errorResponse(id, protocol.FailOutcome("PARTIAL_FAILURE", message, outcome, map[string]any{"method": method}), -32000)
}

// batch answers every item under its own ID. When the answers together exceed
// the frame, the longest ones give way, and the others arrive.
func batch(service *serve.Service, items []any, streaming bool) any {
	type answer struct {
		method string
		size   int
	}
	responses, answers, total := []any{}, []answer{}, 2
	for _, item := range items {
		var response map[string]any
		request, _ := item.(map[string]any)
		method, _ := request["method"].(string)
		switch _, hasID := request["id"]; {
		case request == nil:
			response = errorResponse(nil, protocol.Fail("INVALID_INPUT", "A batch holds requests only", nil), -32600)
		case method != "events.subscribe":
			response = single(service, item, streaming)
		case hasID:
			response = errorResponse(request["id"], protocol.Fail("RPC_CHANNEL_UNSUPPORTED", "A subscription cannot be part of a batch", nil), -32000)
		}
		if response == nil {
			continue
		}
		encoded, _ := marshal(response)
		responses, answers = append(responses, response), append(answers, answer{method, len(encoded) + 1})
		total += len(encoded) + 1
	}
	for total > maxFrame {
		longest := 0
		for i := range answers {
			if answers[i].size > answers[longest].size {
				longest = i
			}
		}
		replaced := oversized(answers[longest].method, responses[longest].(map[string]any)["id"])
		encoded, _ := marshal(replaced)
		total += len(encoded) + 1 - answers[longest].size
		responses[longest], answers[longest].size = replaced, len(encoded)+1
	}
	if len(responses) == 0 {
		return nil
	}
	return responses
}

func marshal(value any) ([]byte, error) {
	var buf bytes.Buffer
	encoder := json.NewEncoder(&buf)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}

func isString(value any) bool {
	_, ok := value.(string)
	return ok
}

func validID(request map[string]any) bool {
	id, ok := request["id"]
	if !ok {
		return true
	}
	switch item := id.(type) {
	case string:
		return len(item) <= maxID
	case int, int64, nil:
		return true
	default:
		return false
	}
}

type bufReader struct{ r *bufio.Reader }

func (b bufReader) readLine(limit int) ([]byte, error) {
	frame := make([]byte, 0, 4096)
	for {
		chunk, err := b.r.ReadSlice('\n')
		if err == nil {
			chunk = chunk[:len(chunk)-1]
		}
		remaining := limit - len(frame)
		if len(chunk) > remaining {
			chunk = chunk[:remaining]
		}
		frame = append(frame, chunk...)
		// Keep draining an oversized frame to LF; its suffix is never a request.
		if err != bufio.ErrBufferFull {
			return frame, err
		}
	}
}
