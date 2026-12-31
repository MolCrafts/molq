// Package client implements the public RPC wire shared by Go clients.
// It has no registry, Scheduler, Transport or serve dependencies.
package client

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/MolCrafts/molq/protocol"
)

const maxFrame = 1048576

// margin is what a call with a time limit of its own gets on top of it, so that
// serve ends the operation, and says how, before the client gives up on it.
const margin = 15 * time.Second

// Options selects an explicit endpoint or a temporary stdio serve process.
type Options struct {
	Endpoint, Token, Registry, Config, Executable string
	Timeout                                       time.Duration
}

// Wire is one serialized RPC session. A stdio session whose process failed never
// reconnects implicitly; over HTTP every call stands for itself.
type Wire struct {
	options  Options
	gate     chan struct{}
	process  *exec.Cmd
	in       io.WriteCloser
	stdout   io.ReadCloser
	out      *bufio.Reader
	waitOnce sync.Once
	waitDone chan struct{}
	waitErr  error
	sequence int
	hello    bool
	failed   bool
}

// New constructs a lazy wire without starting a process or accessing storage.
func New(options Options) *Wire {
	if options.Timeout <= 0 {
		options.Timeout = 130 * time.Second
	}
	return &Wire{options: options, gate: make(chan struct{}, 1), waitDone: make(chan struct{})}
}

// Call sends one public request with a finite deadline and no automatic resend.
func (c *Wire) Call(method string, params map[string]any) (any, error) {
	return c.CallContext(context.Background(), method, params)
}

// CallContext honors the caller's deadline, including stdio reads and writes.
// A request with timeout_seconds may take that long, whatever the wire's own limit.
func (c *Wire) CallContext(ctx context.Context, method string, params map[string]any) (any, error) {
	limit := c.options.Timeout
	if seconds, ok := protocol.Int(params["timeout_seconds"]); ok {
		limit = max(limit, time.Duration(seconds)*time.Second+margin)
	}
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, connectionError(false, err)
	}
	select {
	case c.gate <- struct{}{}:
		defer func() { <-c.gate }()
	case <-ctx.Done():
		return nil, connectionError(false, ctx.Err())
	}
	if c.failed {
		return nil, protocol.Fail("RUNTIME_UNAVAILABLE", "RPC session is closed", nil)
	}
	if method != "molq.hello" && !c.hello {
		hello, err := c.request(ctx, "molq.hello", map[string]any{})
		if err != nil {
			return nil, err
		}
		if err := c.verifyHello(hello); err != nil {
			return nil, err
		}
	}
	result, err := c.request(ctx, method, params)
	if err == nil && method == "molq.hello" {
		err = c.verifyHello(result)
	}
	return result, err
}

// Closed reports whether the session is over: no call on it will be sent.
func (c *Wire) Closed() bool {
	c.gate <- struct{}{}
	defer func() { <-c.gate }()
	return c.failed
}

func (c *Wire) verifyHello(value any) error {
	hello, _ := value.(map[string]any)
	registryID, ok := hello["registry_id"].(string)
	if !ok || registryID == "" {
		return protocol.Fail("RUNTIME_UNAVAILABLE", "Invalid RPC handshake", nil)
	}
	c.hello = true
	return nil
}

func (c *Wire) start() error {
	if c.process != nil {
		return nil
	}
	executable := c.options.Executable
	if executable == "" {
		var err error
		executable, err = os.Executable()
		if err != nil {
			return err
		}
	}
	args := []string{"serve", "--stdio"}
	if c.options.Config != "" {
		args = append(args, "--config", c.options.Config)
	}
	if c.options.Registry != "" {
		args = append(args, "--registry", c.options.Registry)
	}
	cmd := exec.Command(executable, args...)
	cmd.Stderr = os.Stderr
	// Ctrl-C ends this client. The serve process ends when its input does, after
	// the operation it is working on.
	ownProcessGroup(cmd)
	in, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		in.Close()
		return err
	}
	if err := cmd.Start(); err != nil {
		in.Close()
		out.Close()
		return err
	}
	c.process, c.in, c.stdout, c.out = cmd, in, out, bufio.NewReader(out)
	return nil
}

func (c *Wire) request(ctx context.Context, method string, params map[string]any) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, connectionError(false, err)
	}
	c.sequence++
	id := c.sequence
	payload, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
	if err != nil || len(payload) > maxFrame {
		return nil, protocol.Fail("INVALID_INPUT", "Invalid or oversized RPC frame", nil)
	}
	mutation := protocol.Current().IsMutation(method)
	exchange := c.overStdio
	if c.options.Endpoint != "" {
		exchange = c.overHTTP
	}
	frame, sent, err := exchange(ctx, payload)
	var failure *protocol.Error
	if errors.As(err, &failure) {
		return nil, failure
	}
	if err != nil {
		return nil, connectionError(sent && mutation, err)
	}
	result, err := answer(frame, id)
	if err != nil && !errors.As(err, &failure) {
		// What the peer says next on this stream could be anything.
		c.abort()
		return nil, connectionError(mutation, err)
	}
	return result, err
}

// overHTTP posts one frame. sent reports whether the peer may have received it.
func (c *Wire) overHTTP(ctx context.Context, payload []byte) (frame []byte, sent bool, err error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.options.Endpoint, "/")+"/rpc", bytes.NewReader(payload))
	if err != nil {
		return nil, false, protocol.Fail("INVALID_INPUT", "Invalid RPC endpoint", nil)
	}
	request.Header.Set("Authorization", "Bearer "+c.options.Token)
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return nil, true, err
	}
	defer response.Body.Close()
	frame, err = io.ReadAll(io.LimitReader(response.Body, maxFrame+1))
	switch {
	case err != nil:
		return nil, true, err
	case len(frame) > maxFrame:
		return nil, true, errors.New("oversized RPC response")
	case !json.Valid(frame):
		// A proxy in between, or another program on this port.
		return nil, true, fmt.Errorf("the answer is not JSON: HTTP %s", response.Status)
	}
	return frame, true, nil
}

// overStdio writes one frame to the serve process and reads its answer.
func (c *Wire) overStdio(ctx context.Context, payload []byte) (frame []byte, sent bool, err error) {
	if err := c.start(); err != nil {
		return nil, false, err
	}
	type reply struct {
		frame []byte
		err   error
	}
	ready := make(chan reply, 1)
	go func() {
		if _, err := c.in.Write(append(payload, '\n')); err != nil {
			ready <- reply{err: err}
			return
		}
		for {
			line, err := c.readFrame()
			var envelope map[string]any
			if err == nil && json.Unmarshal(line, &envelope) == nil && envelope["method"] == "events" && envelope["id"] == nil {
				continue
			}
			ready <- reply{line, err}
			return
		}
	}()
	select {
	case result := <-ready:
		if result.err != nil {
			c.abort()
			return nil, true, fmt.Errorf("the serve process ended or broke off: %w", result.err)
		}
		return result.frame, true, nil
	case <-ctx.Done():
		c.abort()
		<-ready
		return nil, true, ctx.Err()
	}
}

// answer reads one response. A *protocol.Error is what serve answered; any other
// error means that the frame is no answer to this request.
func answer(frame []byte, id int) (any, error) {
	var envelope map[string]any
	if err := protocol.Unmarshal(frame, &envelope); err != nil {
		return nil, fmt.Errorf("invalid RPC response: %w", err)
	}
	if envelope["jsonrpc"] != "2.0" {
		return nil, errors.New("the answer is not JSON-RPC 2.0")
	}
	failure, hasError := envelope["error"].(map[string]any)
	if number, ok := protocol.Int(envelope["id"]); (!ok || number != id) && !(hasError && envelope["id"] == nil) {
		return nil, errors.New("the answer belongs to another request")
	}
	if !hasError {
		result, ok := envelope["result"]
		if !ok {
			return nil, errors.New("the answer has neither a result nor an error")
		}
		return result, nil
	}
	data, _ := failure["data"].(map[string]any)
	kind, _ := data["kind"].(string)
	message, _ := data["message"].(string)
	outcome, _ := data["outcome"].(string)
	details, _ := data["context"].(map[string]any)
	if kind == "" {
		return nil, errors.New("the error of the answer has no kind")
	}
	return nil, protocol.FailOutcome(kind, message, outcome, details)
}

func (c *Wire) readFrame() ([]byte, error) {
	frame := make([]byte, 0, 4096)
	for {
		chunk, err := c.out.ReadSlice('\n')
		if err == nil {
			chunk = chunk[:len(chunk)-1]
		}
		if len(frame)+len(chunk) > maxFrame {
			return nil, fmt.Errorf("oversized RPC response")
		}
		frame = append(frame, chunk...)
		if err != bufio.ErrBufferFull {
			return frame, err
		}
	}
}

// connectionError says that no answer came, and why. uncertain is for a mutation
// that the peer may have received.
func connectionError(uncertain bool, cause error) error {
	detail := []byte(cause.Error())
	details := map[string]any{"detail": protocol.Text(detail[:min(len(detail), 512)])}
	if uncertain {
		return protocol.FailOutcome("OUTCOME_UNKNOWN", "RPC connection failed", "unknown", details)
	}
	return protocol.Fail("RUNTIME_UNAVAILABLE", "RPC connection failed", details)
}

// abort ends a stdio session whose stream can no longer be trusted. An HTTP call
// has no such stream: the next one is a new request.
func (c *Wire) abort() {
	if c.options.Endpoint != "" {
		return
	}
	c.failed = true
	if c.process != nil && c.process.Process != nil {
		_ = c.process.Process.Kill()
	}
	if c.in != nil {
		_ = c.in.Close()
	}
	if c.stdout != nil {
		_ = c.stdout.Close()
	}
	c.reap()
}

func (c *Wire) reap() {
	if c.process == nil {
		return
	}
	c.waitOnce.Do(func() { go func() { c.waitErr = c.process.Wait(); close(c.waitDone) }() })
}

// Close drains the temporary serve process within a bound; accepted jobs survive.
func (c *Wire) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), c.options.Timeout)
	defer cancel()
	select {
	case c.gate <- struct{}{}:
		defer func() { <-c.gate }()
	case <-ctx.Done():
		return connectionError(false, ctx.Err())
	}
	c.failed = true
	if c.process == nil {
		return nil
	}
	_ = c.in.Close()
	c.reap()
	timer := time.NewTimer(c.options.Timeout)
	defer timer.Stop()
	select {
	case <-c.waitDone:
		return c.waitErr
	case <-timer.C:
		_ = c.process.Process.Kill()
		if c.stdout != nil {
			_ = c.stdout.Close()
		}
		<-c.waitDone
		return c.waitErr
	}
}
