//go:build !windows

package client

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

// Ctrl-C in a terminal signals the whole process group of the client. A serve
// process in it would die in the middle of a submission.
func TestServeHasItsOwnProcessGroup(t *testing.T) {
	script := filepath.Join(t.TempDir(), "molq")
	body := "#!/bin/sh\nread -r line\nprintf '{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"registry_id\":\"r\"}}\\n'\nread -r line\n"
	if err := os.WriteFile(script, []byte(body), 0o700); err != nil {
		t.Fatal(err)
	}
	wire := New(Options{Executable: script, Timeout: 5 * time.Second})
	defer wire.Close()
	if _, err := wire.Call("molq.hello", nil); err != nil {
		t.Fatal(err)
	}
	group, err := syscall.Getpgid(wire.process.Process.Pid)
	if err != nil || group == syscall.Getpgrp() {
		t.Fatalf("group %d of the client, err %v", group, err)
	}
}
