package transport

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os/exec"
	"strings"
	"time"

	"github.com/MolCrafts/molq/protocol"
)

// messageLimit bounds one line of a conversation: one command result as JSON.
const messageLimit = 8 * outputLimit

// Converse runs a program of the site on this machine and exchanges JSON lines
// with it: request first, then a reply to each message until answer has none.
// started tells whether the program ran at all.
func Converse(ctx context.Context, argv []string, limit time.Duration, request any, answer func(message []byte) (reply any, err error)) (started bool, err error) {
	runCtx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	cmd := exec.CommandContext(runCtx, argv[0], argv[1:]...)
	configureCommand(cmd)
	cmd.WaitDelay = 2 * time.Second
	var stderr tail
	cmd.Stderr = &stderr
	broken := func(message string, cause error) error {
		detail := map[string]any{"command": argv[0], "stderr": strings.ToValidUTF8(strings.TrimSpace(string(stderr.data)), "\uFFFD")}
		if cause != nil {
			detail["detail"] = cause.Error()
		}
		if runCtx.Err() != nil {
			message = "The program did not finish in time"
		}
		return protocol.Fail("SCHEDULER_UNAVAILABLE", message, detail)
	}
	input, err := cmd.StdinPipe()
	if err != nil {
		return false, broken("Cannot start the program", err)
	}
	output, err := cmd.StdoutPipe()
	if err != nil {
		return false, broken("Cannot start the program", err)
	}
	if err := cmd.Start(); err != nil {
		return false, broken("Cannot start the program", err)
	}
	finished := false
	finish := func() {
		if finished {
			return
		}
		finished = true
		_ = input.Close()
		// It has said everything, so whatever it still does is not waited for.
		timer := time.AfterFunc(2*time.Second, cancel)
		_, _ = io.Copy(io.Discard, output)
		_ = cmd.Wait()
		timer.Stop()
	}
	defer finish()
	lines := bufio.NewScanner(output)
	lines.Buffer(make([]byte, 0, 64<<10), messageLimit)
	send := json.NewEncoder(input)
	for reply := request; reply != nil; {
		if err := send.Encode(reply); err != nil {
			finish()
			return true, broken("The program stopped reading", err)
		}
		if !lines.Scan() {
			finish()
			return true, broken("The program ended without an answer", lines.Err())
		}
		if reply, err = answer(bytes.Clone(lines.Bytes())); err != nil {
			return true, err
		}
	}
	return true, nil
}

// tail keeps the end of what a program writes.
type tail struct{ data []byte }

func (t *tail) Write(p []byte) (int, error) {
	t.data = append(t.data, p...)
	t.data = bytes.Clone(t.data[max(0, len(t.data)-2048):])
	return len(p), nil
}
