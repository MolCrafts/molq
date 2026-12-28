//go:build !windows

package transport

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/MolCrafts/molq/protocol"
)

// relayTo is a transport program that hands the command line to a script.
func relayTo(t *testing.T, body string) Transport {
	t.Helper()
	name := filepath.Join(t.TempDir(), "relay")
	if err := os.WriteFile(name, []byte("#!/bin/sh\nshift 2\n"+body+"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	return Create(map[string]any{"command": []any{name}})
}

// bothSides runs a test through the local helper and through a remote shell.
func bothSides(t *testing.T, check func(t *testing.T, target Transport)) {
	t.Run("local", func(t *testing.T) { check(t, Local{}) })
	for _, shell := range []string{"/bin/sh", "/bin/dash"} {
		if _, err := os.Stat(shell); err == nil {
			t.Run(shell, func(t *testing.T) { check(t, relayTo(t, "exec "+shell+` -c "$*"`)) })
		}
	}
}

func fileFailure(t *testing.T, err error, outcome, reason string) {
	t.Helper()
	var failure *protocol.Error
	if !errors.As(err, &failure) || failure.Kind != "FILE_UNAVAILABLE" || failure.Outcome != outcome {
		t.Fatalf("error = %#v, want FILE_UNAVAILABLE %s", err, outcome)
	}
	if got, _ := failure.Context["reason"].(string); got != reason {
		t.Fatalf("reason = %q, want %q (%#v)", got, reason, failure)
	}
}

func TestWriteOntoADirectoryIsRefused(t *testing.T) {
	bothSides(t, func(t *testing.T, target Transport) {
		dir := filepath.Join(t.TempDir(), "sub")
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		link := dir + "-link"
		if err := os.Symlink(dir, link); err != nil {
			t.Fatal(err)
		}
		zero := 0
		for _, name := range []string{dir, link} {
			for _, offset := range []*int{nil, &zero} {
				fileFailure(t, target.Write(context.Background(), name, []byte("x"), offset), "not_applied", "is_directory")
			}
		}
		if left, _ := os.ReadDir(dir); len(left) != 0 {
			t.Fatalf("files in the directory: %v", left)
		}
	})
}

func TestReadSaysWhyAFileIsUnavailable(t *testing.T) {
	bothSides(t, func(t *testing.T, target Transport) {
		dir := t.TempDir()
		_, err := target.Read(context.Background(), filepath.Join(dir, "missing"), 0, 8)
		fileFailure(t, err, "not_applied", "not_found")
		_, err = target.Read(context.Background(), dir, 0, 8)
		fileFailure(t, err, "not_applied", "is_directory")
	})
}

func TestWriteKeepsTheModeAndFollowsTheUmask(t *testing.T) {
	previous := syscall.Umask(0o027)
	defer syscall.Umask(previous)
	bothSides(t, func(t *testing.T, target Transport) {
		dir := t.TempDir()
		zero := 0
		mode := func(name string) os.FileMode {
			t.Helper()
			info, err := os.Stat(name)
			if err != nil {
				t.Fatal(err)
			}
			return info.Mode().Perm()
		}
		write := func(name string, offset *int) {
			t.Helper()
			if err := target.Write(context.Background(), name, []byte("new"), offset); err != nil {
				t.Fatal(err)
			}
			if data, _ := os.ReadFile(name); !bytes.HasPrefix(data, []byte("new")) {
				t.Fatalf("content = %q", data)
			}
		}
		for _, offset := range []*int{nil, &zero} {
			for _, want := range []os.FileMode{0o755, 0o604, 0o660} {
				name := filepath.Join(dir, "run "+want.String())
				if err := os.WriteFile(name, []byte("old"), 0o600); err != nil || os.Chmod(name, want) != nil {
					t.Fatal(err)
				}
				write(name, offset)
				if got := mode(name); got != want {
					t.Errorf("rewritten file: mode = %o, want %o", got, want)
				}
			}
		}
		write(filepath.Join(dir, "made", "new"), nil)
		write(filepath.Join(dir, "made", "at-zero"), &zero)
		for name, want := range map[string]os.FileMode{"made": 0o750, "made/new": 0o640, "made/at-zero": 0o640} {
			if got := mode(filepath.Join(dir, name)); got != want {
				t.Errorf("%s: mode = %o, want %o", name, got, want)
			}
		}
		if left, _ := filepath.Glob(filepath.Join(dir, "*.tmp")); len(left) != 0 {
			t.Errorf("left behind: %v", left)
		}
	})
}

// The far cat sees a lost connection as the end of its input.
func TestLostConnectionKeepsTheCompleteFile(t *testing.T) {
	zero := 0
	for _, offset := range []*int{nil, &zero} {
		dir := t.TempDir()
		name := filepath.Join(dir, "precious")
		if err := os.WriteFile(name, []byte("the complete old file"), 0o600); err != nil {
			t.Fatal(err)
		}
		target := relayTo(t, `head -c 5 | sh -c "$*"; exit 255`)
		if err := target.Write(context.Background(), name, []byte("new complete content"), offset); err == nil {
			t.Fatal("a lost connection was reported as success")
		}
		if data, _ := os.ReadFile(name); string(data) != "the complete old file" {
			t.Errorf("file after a lost connection: %q", data)
		}
		if left, _ := os.ReadDir(dir); len(left) != 1 {
			t.Errorf("left behind: %v", left)
		}
		target = relayTo(t, `head -c 5 | sh -c "$*"`)
		fileFailure(t, target.Write(context.Background(), name, []byte("new complete content"), offset), "not_applied", "")
	}
}

// Every login shell passes the words on unchanged, whatever they contain.
func TestLoginShellsPassWordsUnchanged(t *testing.T) {
	words := []string{"printf", "%s|", "plain", "", "it's", "two\nlines\n", "wow!x !!", `back\slash\\ \n \012`, "a\tb", "$HOME `id` \"q\" *", "温度", "-n", "%d%%", "~"}
	want := strings.Join(words[2:], "|") + "|"
	for _, shell := range []string{"/bin/sh", "/bin/dash", "/bin/bash", "/bin/zsh", "/bin/ksh", "/bin/csh", "/bin/tcsh", "/usr/bin/fish"} {
		if _, err := os.Stat(shell); err != nil {
			continue
		}
		t.Run(shell, func(t *testing.T) {
			target := relayTo(t, "exec "+shell+` -c "$*"`)
			result, err := target.Run(context.Background(), words, 10*time.Second, nil, false)
			if err != nil || string(result.Stdout) != want {
				t.Fatalf("got %q (%s), %v\nwant %q", result.Stdout, result.Stderr, err, want)
			}
			script := "read line\nif [ \"$line\" = 'it is' ]; then\n  exit 7\nfi"
			result, err = target.Run(context.Background(), []string{"sh", "-c", script}, 10*time.Second, []byte("it is\n"), true)
			if err != nil || result.ReturnCode != 7 {
				t.Fatalf("script with input: %#v %s, %v", result.ReturnCode, result.Stderr, err)
			}
			name := filepath.Join(t.TempDir(), "it's here", "data")
			if err := target.Write(context.Background(), name, []byte("text"), nil); err != nil {
				t.Fatal(err)
			}
			if data, err := target.Read(context.Background(), name, 1, 2); err != nil || string(data) != "ex" {
				t.Fatalf("read = %q, %v", data, err)
			}
		})
	}
}

// A helper that keeps the output open does not undo what the command did.
func TestCommandThatLeavesAHelperBehindHasSucceeded(t *testing.T) {
	result, err := (Local{}).Run(context.Background(), []string{"sh", "-c", "sleep 20 & echo answered"}, 10*time.Second, nil, false)
	if err != nil || string(result.Stdout) != "answered\n" {
		t.Fatalf("result = %q, %v", result.Stdout, err)
	}
}

func TestAbridgedOutputLetsTheCommandFinish(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "finished")
	script := `echo first; i=0; while [ $i -lt 40 ]; do printf '%065536d' 0; i=$((i+1)); done; echo last; : > "$1"`
	for _, target := range []Transport{Local{}, relayTo(t, `exec sh -c "$*"`)} {
		result, err := target.Run(Abridge(context.Background()), []string{"sh", "-c", script, "sh", marker}, 10*time.Second, nil, false)
		if err != nil {
			t.Fatal(err)
		}
		text := result.Text()
		if len(text) > abridgedLimit+100 || !strings.HasPrefix(text, "first\n") || !strings.HasSuffix(text, "last\n") || !strings.Contains(text, "bytes left out") {
			t.Fatalf("%d bytes: %.40q ... %q", len(text), text, text[len(text)-40:])
		}
		if err := os.Remove(marker); err != nil {
			t.Fatal("the command was stopped")
		}
	}
	short, err := (Local{}).Run(Abridge(context.Background()), []string{"echo", "all"}, time.Second, nil, false)
	if err != nil || short.Text() != "all\n" {
		t.Fatalf("short output = %q, %v", short.Text(), err)
	}
}
