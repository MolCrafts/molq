// Package transport runs target commands and file I/O. It does not know schedulers.
package transport

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"sync/atomic"
	"time"

	"github.com/MolCrafts/molq/protocol"
)

const outputLimit = 1048576
const fileChunkLimit = 262144
const fileBlockSize = 65536

// Result is one bounded command result.
type Result struct {
	ReturnCode int
	Stdout     []byte
	Stderr     []byte
}

// Text decodes stdout without treating stderr as state.
func (r Result) Text() string { return strings.ToValidUTF8(string(r.Stdout), "\uFFFD") }

// Transport is target I/O with deadlines. input is sent only when hasInput is set.
type Transport interface {
	Run(ctx context.Context, argv []string, timeout time.Duration, input []byte, hasInput bool) (Result, error)
	Read(ctx context.Context, path string, offset, limit int) ([]byte, error)
	Write(ctx context.Context, path string, data []byte, offset *int) error
}

// Local runs commands on this machine without a shell.
type Local struct{}

// SSH invokes system OpenSSH. Connection setup stays in OpenSSH. Alias is a
// name OpenSSH resolves itself; a machine that was just opened has none, so it
// is reached at Address instead.
type SSH struct {
	Alias   string
	Address Address
}

// Address is an SSH destination outside the user's OpenSSH configuration.
type Address struct {
	Host, User, ProxyJump, IdentityFile string
	Port                                int
	// Opening names one opening of the machine. A later machine at the same
	// address has other host keys, so each opening gets a connection and a
	// known-hosts file of its own.
	Opening string
}

// None fails every call. It stands for a transport molq does not know, so that
// nothing meant for another machine ever runs on this one.
type None struct{}

// Create selects the configured transport.
func Create(definition map[string]any) Transport {
	word := func(source map[string]any, key string) string { text, _ := source[key].(string); return text }
	if argv, config := protocol.Program(definition); len(argv) > 0 {
		return Program{argv: argv, config: config, connection: definition["connection"]}
	}
	switch definition["kind"] {
	case "ssh":
		if at, ok := definition["connection"].(map[string]any); ok {
			port, _ := protocol.Int(at["port"])
			return SSH{Address: Address{Host: word(at, "host"), User: word(at, "user"), Port: port,
				ProxyJump: word(at, "proxy_jump"), IdentityFile: word(at, "identity_file"), Opening: word(definition, "opening")}}
		}
		return SSH{Alias: word(definition, "alias")}
	case "local":
		return Local{}
	}
	return None{} // Never this host by default.
}

func noTarget() error {
	return protocol.Fail("TRANSPORT_UNAVAILABLE", "Unknown transport of this Cluster", map[string]any{
		"dispatched": false,
	})
}

func (None) Run(context.Context, []string, time.Duration, []byte, bool) (Result, error) {
	return Result{}, noTarget()
}

func (None) Read(context.Context, string, int, int) ([]byte, error) { return nil, noTarget() }

func (None) Write(context.Context, string, []byte, *int) error { return noTarget() }

func (Local) Run(ctx context.Context, argv []string, timeout time.Duration, input []byte, hasInput bool) (Result, error) {
	if len(argv) == 0 {
		return Result{}, protocol.Fail("TRANSPORT_UNAVAILABLE", "Cannot start target command", map[string]any{"command": "", "dispatched": false})
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(runCtx, argv[0], argv[1:]...)
	configureCommand(cmd)
	cmd.WaitDelay = 2 * time.Second
	var exceeded atomic.Bool
	stdout, stderr := captures(ctx, &exceeded, cancel)
	cmd.Stdout, cmd.Stderr = stdout, stderr
	if hasInput {
		cmd.Stdin = bytes.NewReader(input)
	}
	err := cmd.Run()
	dispatched := cmd.Process != nil
	if errors.Is(err, exec.ErrWaitDelay) {
		// The command exited, but a helper still owns an inherited output pipe.
		// Stop only this command's process group; detached allocations own theirs.
		_ = cmd.Cancel()
		err = nil // It succeeded, and what it wrote is here.
	}
	if exceeded.Load() {
		return Result{}, protocol.Fail("PARTIAL_FAILURE", "Command output exceeds bounded frame size", map[string]any{"command": argv[0], "limit": outputLimit, "dispatched": dispatched})
	}
	if err != nil && runCtx.Err() != nil {
		message := "Target command cancelled"
		if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
			message = "Target command deadline exceeded"
		}
		return Result{}, protocol.Fail("TRANSPORT_UNAVAILABLE", message, map[string]any{"command": argv[0], "dispatched": dispatched})
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return Result{ReturnCode: exitErr.ExitCode(), Stdout: stdout.Bytes(), Stderr: stderr.Bytes()}, nil
	}
	if err != nil {
		if _, ok := err.(*protocol.Error); ok {
			return Result{}, err
		}
		return Result{}, protocol.Fail("TRANSPORT_UNAVAILABLE", "Target command failed", map[string]any{"command": argv[0], "dispatched": dispatched})
	}
	return Result{Stdout: stdout.Bytes(), Stderr: stderr.Bytes()}, nil
}

func (s SSH) Run(ctx context.Context, argv []string, timeout time.Duration, input []byte, hasInput bool) (Result, error) {
	remote := shellJoin(argv)
	args, err := s.Command()
	if err != nil {
		return Result{}, err
	}
	args = append(args, "--", s.Destination(), remote)
	result, err := (Local{}).Run(ctx, args, timeout, input, hasInput)
	if err == nil && result.ReturnCode == 255 {
		failure := sshFailure(result.Stderr)
		failure.Context["dispatched"] = failure.Kind != "AUTH_REQUIRED"
		return Result{}, failure
	}
	return result, err
}

func (s SSH) Read(ctx context.Context, path string, offset, limit int) ([]byte, error) {
	return readRemote(ctx, s, path, offset, limit)
}

func (s SSH) Write(ctx context.Context, path string, data []byte, offset *int) error {
	return writeRemote(ctx, s, path, data, offset)
}

// Quote makes one word for a POSIX shell, and for rsync, which reads quotes but
// no backslash in --rsh.
func Quote(word string) string {
	return "'" + strings.ReplaceAll(word, "'", `'"'"'`) + "'"
}

// shellJoin spells argv for the login shell of the target, whichever it is. csh
// ends a quoted word at a newline and replaces "!" even inside quotes, and fish
// reads backslashes there. A command line with any of these is sent encoded, to
// be decoded and run by sh.
func shellJoin(argv []string) string {
	parts := make([]string, len(argv))
	for i, arg := range argv {
		parts[i] = Quote(arg)
	}
	line := strings.Join(parts, " ")
	if !strings.ContainsFunc(strings.Join(argv, ""), special) {
		return line
	}
	var encoded strings.Builder
	for _, char := range []byte(line) {
		if special(rune(char)) {
			fmt.Fprintf(&encoded, `\0%03o`, char)
		} else {
			encoded.WriteByte(char)
		}
	}
	return `sh -c 'eval "$(printf %b "$1")"' sh '` + encoded.String() + "'"
}

func special(char rune) bool {
	return char < ' ' || char == '\'' || char == '\\' || char == '!' || char == 0x7f
}
