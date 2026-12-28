package transport

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/MolCrafts/molq/protocol"
)

// Destination is what follows the options on an ssh command line, and what
// precedes the colon of an rsync operand.
func (s SSH) Destination() string {
	if s.Alias != "" {
		return s.Alias
	}
	return s.Address.Host
}

// Command is also used by rsync. An alias that already has a ControlPath
// keeps that OpenSSH master; molq does not override it and does not close it.
// Without one, authentication and later I/O share a private ControlPath.
func (s SSH) Command() ([]string, error) {
	args := []string{"ssh", "-T", "-o", "BatchMode=yes"}
	if s.Alias != "" && userControlsMultiplexing(s.Alias) {
		return args, nil
	}
	dir := controlDirectory()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode().Perm() != 0o700 {
		return nil, protocol.Fail("TRANSPORT_UNAVAILABLE", "Unsafe SSH control directory", nil)
	}
	name := s.Alias
	if name == "" {
		name = fmt.Sprintf("%#v", s.Address)
	}
	key := destinationKey(name)
	socket := filepath.Join(dir, key[:socketNameLength])
	if at := s.Address; s.Alias == "" {
		// The first host key of an opening is accepted and then held.
		args = append(args, "-o", "StrictHostKeyChecking=accept-new", "-o", "UserKnownHostsFile="+filepath.Join(dir, key+".hosts"),
			"-o", "ConnectTimeout=15", "-o", "ServerAliveInterval=15")
		if at.Port != 0 {
			args = append(args, "-p", strconv.Itoa(at.Port))
		}
		if at.IdentityFile != "" {
			args = append(args, "-o", "IdentitiesOnly=yes")
		}
		for _, option := range [][2]string{{"-l", at.User}, {"-J", at.ProxyJump}, {"-i", at.IdentityFile}} {
			if option[1] != "" {
				args = append(args, option[0], option[1])
			}
		}
	}
	return append(args, "-o", "ControlMaster=auto", "-o", "ControlPersist=600", "-o", "ControlPath="+socket), nil
}

func destinationKey(destination string) string {
	digest := sha256.Sum256([]byte(destination))
	return fmt.Sprintf("%x", digest[:12])
}

// Forget removes the known host key of a machine that is gone.
func Forget(definition map[string]any) {
	if target, ok := Create(definition).(SSH); ok && target.Alias == "" {
		_ = os.Remove(filepath.Join(controlDirectory(), destinationKey(fmt.Sprintf("%#v", target.Address))+".hosts"))
	}
}

// The path of a Unix socket holds 103 bytes on macOS and the BSDs, and OpenSSH
// creates the socket under a name that is 17 bytes longer.
const (
	socketNameLength = 16
	socketPathLimit  = 103 - 17
)

// controlDirectory is beside the other temporary files, or in /tmp where that
// path is too long for a socket.
func controlDirectory() string {
	name := fmt.Sprintf("molq-ssh-%d", os.Getuid())
	dir := filepath.Join(os.TempDir(), name)
	if len(dir)+1+socketNameLength > socketPathLimit && runtime.GOOS != "windows" {
		return filepath.Join("/tmp", name)
	}
	return dir
}

// userControlsMultiplexing reports whether OpenSSH already has a ControlPath
// for alias. A failed probe keeps the private master rather than failing the
// operation before the real command runs.
func userControlsMultiplexing(alias string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	result, err := (Local{}).Run(ctx, []string{"ssh", "-G", "--", alias}, 3*time.Second, nil, false)
	if err != nil || result.ReturnCode != 0 {
		return false
	}
	for _, line := range strings.Split(result.Text(), "\n") {
		key, value, ok := strings.Cut(strings.TrimSpace(line), " ")
		if !ok || !strings.EqualFold(key, "controlpath") {
			continue
		}
		value = strings.TrimSpace(value)
		return value != "" && !strings.EqualFold(value, "none")
	}
	return false
}

func (s SSH) Authenticate(ctx context.Context, code string) error {
	if code == "" || len(code) > 4096 || strings.ContainsAny(code, "\r\n\x00") {
		return protocol.Fail("INVALID_INPUT", "Expected one authentication response", nil)
	}
	dir, err := os.MkdirTemp("", "molq-auth-")
	if err != nil {
		return protocol.Fail("TRANSPORT_UNAVAILABLE", "Cannot create authentication helper", nil)
	}
	defer os.RemoveAll(dir)
	response := filepath.Join(dir, "response")
	if err := os.WriteFile(response, []byte(code+"\n"), 0o600); err != nil {
		return err
	}
	askpass := filepath.Join(dir, "askpass")
	script := "#!/bin/sh\n" + shellJoin([]string{"cat", response}) + "\n" + shellJoin([]string{"rm", "-f", "--", response}) + "\n"
	if err := os.WriteFile(askpass, []byte(script), 0o700); err != nil {
		return err
	}
	args, err := s.Command()
	if err != nil {
		return err
	}
	// Put the interactive override first: OpenSSH uses the first option value.
	args = append([]string{"ssh", "-o", "BatchMode=no", "-o", "NumberOfPasswordPrompts=1"}, args[1:]...)
	args = append(args, "--", s.Destination(), "true")
	args = append([]string{"env", "SSH_ASKPASS=" + askpass, "SSH_ASKPASS_REQUIRE=force", "DISPLAY=:0"}, args...)
	authCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	result, err := (Local{}).Run(authCtx, args, 60*time.Second, nil, false)
	if err != nil {
		if errors.Is(authCtx.Err(), context.DeadlineExceeded) {
			return protocol.Fail("CONNECTION_TIMEOUT", "Authentication connection timed out", nil)
		}
		return protocol.Fail("TRANSPORT_UNAVAILABLE", "Authentication connection failed", nil)
	}
	if result.ReturnCode != 0 {
		failure := sshFailure(result.Stderr)
		// OpenSSH diagnostics can explain local setup failures as well as network
		// failures. Redact the response before bounding or exposing that text.
		diagnostic := strings.TrimSpace(strings.ReplaceAll(string(result.Stderr), code, "[redacted]"))
		if len(diagnostic) > 2048 {
			diagnostic = diagnostic[:2048]
		}
		failure.Context["diagnostic"] = strings.ToValidUTF8(diagnostic, "\uFFFD")
		return failure
	}
	return nil
}

func sshFailure(stderr []byte) *protocol.Error {
	text := strings.ToLower(string(stderr))
	var failure *protocol.Error
	if strings.Contains(text, "permission denied") || strings.Contains(text, "authentication failed") || strings.Contains(text, "verification code") {
		failure = protocol.Fail("AUTH_REQUIRED", "SSH authentication was rejected", nil)
	} else {
		failure = protocol.Fail("TRANSPORT_UNAVAILABLE", "SSH connection failed", nil)
	}
	diagnostic := strings.TrimSpace(string(stderr))
	if len(diagnostic) > 2048 {
		diagnostic = diagnostic[:2048]
	}
	if diagnostic != "" {
		failure.Context["diagnostic"] = strings.ToValidUTF8(diagnostic, "\uFFFD")
	}
	return failure
}
