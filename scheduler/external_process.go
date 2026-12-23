package scheduler

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// pluginFrameLimit matches the public RPC frame bound.
const pluginFrameLimit = 1048576

// pluginStderrLine bounds one forwarded diagnostic line.
const pluginStderrLine = 4096

var (
	errPluginNotSent = errors.New("request was not delivered to the external Scheduler")
	errPluginExited  = errors.New("external Scheduler process exited")
)

type pluginReply struct {
	result json.RawMessage
	err    *pluginError
}

type pluginError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data"`
}

// pluginProcess is one long-lived child speaking JSON-RPC 2.0 on stdio.
type pluginProcess struct {
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	writeMu sync.Mutex
	mu      sync.Mutex
	pending map[string]chan pluginReply
	next    int64
	done    chan struct{}
	reason  string
	// frames counts frames read from the child. A call compares it before and
	// after waiting, so silence detection never depends on the wall clock.
	frames atomic.Uint64
}

func startPlugin(argv []string, log io.Writer, prefix string) (*pluginProcess, error) {
	cmd := exec.Command(argv[0], argv[1:]...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	process := &pluginProcess{cmd: cmd, stdin: stdin, pending: map[string]chan pluginReply{}, done: make(chan struct{})}
	var readers sync.WaitGroup
	readers.Go(func() { process.read(stdout) })
	readers.Go(func() { forwardLines(stderr, log, prefix) })
	go func() {
		readers.Wait()
		_ = cmd.Wait()
	}()
	return process, nil
}

// forwardLines copies child diagnostics into the serve log, one bounded line
// at a time. The child never writes protocol data to stderr.
func forwardLines(stream io.Reader, log io.Writer, prefix string) {
	reader := bufio.NewReaderSize(stream, pluginStderrLine)
	for {
		line, err := reader.ReadSlice('\n')
		if len(line) > 0 {
			if errors.Is(err, bufio.ErrBufferFull) {
				line = append(line, []byte("…\n")...)
				for errors.Is(err, bufio.ErrBufferFull) {
					_, err = reader.ReadSlice('\n')
				}
			}
			text := bytes.TrimRight(line, "\n")
			_, _ = fmt.Fprintf(log, "%s%s\n", prefix, bytes.ToValidUTF8(text, []byte("�")))
		}
		if err != nil && !errors.Is(err, bufio.ErrBufferFull) {
			return
		}
	}
}

func (p *pluginProcess) read(stdout io.Reader) {
	reason := "exited"
	defer func() { p.finish(reason) }()
	reader := bufio.NewReaderSize(stdout, 65536)
	for {
		frame, err := readFrame(reader)
		if err != nil {
			if errors.Is(err, errFrameTooLarge) {
				reason = "frame exceeds the 1 MiB protocol limit"
				_ = p.cmd.Process.Kill()
			}
			return
		}
		p.frames.Add(1)
		if len(bytes.TrimSpace(frame)) == 0 {
			continue
		}
		var envelope struct {
			JSONRPC string          `json:"jsonrpc"`
			ID      json.RawMessage `json:"id"`
			Result  json.RawMessage `json:"result"`
			Error   *pluginError    `json:"error"`
		}
		if json.Unmarshal(frame, &envelope) != nil || envelope.JSONRPC != "2.0" {
			reason = "invalid JSON-RPC frame"
			_ = p.cmd.Process.Kill()
			return
		}
		p.mu.Lock()
		waiter := p.pending[string(envelope.ID)]
		delete(p.pending, string(envelope.ID))
		p.mu.Unlock()
		if waiter != nil {
			waiter <- pluginReply{result: envelope.Result, err: envelope.Error}
		}
	}
}

var errFrameTooLarge = errors.New("frame too large")

func readFrame(reader *bufio.Reader) ([]byte, error) {
	var frame []byte
	for {
		chunk, err := reader.ReadSlice('\n')
		frame = append(frame, chunk...)
		if len(frame) > pluginFrameLimit+1 {
			return nil, errFrameTooLarge
		}
		if err == nil {
			return frame, nil
		}
		if !errors.Is(err, bufio.ErrBufferFull) {
			return nil, err
		}
	}
}

func (p *pluginProcess) finish(reason string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	select {
	case <-p.done:
		return
	default:
	}
	p.reason = reason
	close(p.done)
}

// heardSince reports whether the child sent any frame after frames was read.
func (p *pluginProcess) heardSince(frames uint64) bool {
	return p.frames.Load() != frames
}

func (p *pluginProcess) alive() bool {
	select {
	case <-p.done:
		return false
	default:
		return true
	}
}

// request sends one frame and waits for its reply. deadline expiry returns
// errPluginTimeout; a frame that was never fully written returns errPluginNotSent.
func (p *pluginProcess) request(deadline <-chan struct{}, method string, params any) (pluginReply, error) {
	p.mu.Lock()
	if !p.alive() {
		p.mu.Unlock()
		return pluginReply{}, errPluginNotSent
	}
	p.next++
	number := p.next
	id := strconv.FormatInt(number, 10)
	waiter := make(chan pluginReply, 1)
	p.pending[id] = waiter
	p.mu.Unlock()
	forget := func() {
		p.mu.Lock()
		delete(p.pending, id)
		p.mu.Unlock()
	}
	encoded, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": number, "method": method, "params": params})
	if err != nil {
		forget()
		return pluginReply{}, err
	}
	if len(encoded) > pluginFrameLimit {
		forget()
		return pluginReply{}, errFrameTooLarge
	}
	written := make(chan error, 1)
	go func() {
		p.writeMu.Lock()
		defer p.writeMu.Unlock()
		_, err := p.stdin.Write(append(encoded, '\n'))
		written <- err
	}()
	select {
	case err := <-written:
		if err != nil {
			forget()
			return pluginReply{}, errPluginNotSent
		}
	case <-deadline:
		forget()
		return pluginReply{}, errPluginTimeout
	}
	select {
	case reply := <-waiter:
		return reply, nil
	case <-p.done:
		forget()
		return pluginReply{}, errPluginExited
	case <-deadline:
		forget()
		return pluginReply{}, errPluginTimeout
	}
}

var errPluginTimeout = errors.New("external Scheduler call timed out")

// stop closes stdin so the child can finish dispatched calls and exit, then
// kills it after grace. Accepted platform jobs are never cancelled.
func (p *pluginProcess) stop(grace time.Duration) {
	_ = p.stdin.Close()
	select {
	case <-p.done:
	case <-time.After(grace):
		_ = p.cmd.Process.Kill()
	}
}

// abandon kills the child and marks it finished at once, without waiting for
// stdout EOF (a grandchild may still hold it), so the next call restarts.
func (p *pluginProcess) abandon(reason string) {
	_ = p.cmd.Process.Kill()
	p.finish(reason)
}
