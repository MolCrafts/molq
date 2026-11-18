package main

import (
	"runtime"
	"slices"
	"testing"

	"github.com/MolCrafts/molq/protocol"
)

func TestSSHArgvMapsConnection(t *testing.T) {
	argv, err := sshArgv(map[string]any{"host": "lv-1.internal", "user": "root", "port": float64(2222), "proxy_jump": "gw.lavas"}, []string{"nvidia-smi", "-L"})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"ssh", "-l", "root", "-p", "2222", "-J", "gw.lavas", "--", "lv-1.internal", "nvidia-smi", "-L"}
	if !slices.Equal(argv, want) {
		t.Fatalf("argv = %q", argv)
	}
	argv, err = sshArgv(map[string]any{"host": "node01"}, nil)
	if err != nil || !slices.Equal(argv, []string{"ssh", "--", "node01"}) {
		t.Fatalf("minimal argv = %q, %v", argv, err)
	}
}

func TestSSHArgvRejectsOptionLikeHost(t *testing.T) {
	for _, connection := range []map[string]any{{}, {"host": "-oProxyCommand=x"}} {
		_, err := sshArgv(connection, nil)
		if item, ok := err.(*protocol.Error); !ok || item.Kind != "INVALID_INPUT" {
			t.Fatalf("%#v = %v", connection, err)
		}
	}
}

func TestRunInteractiveKeepsExitStatus(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX shell fixture")
	}
	if err := runInteractive([]string{"sh", "-c", "exit 0"}); err != nil {
		t.Fatal(err)
	}
	if err := runInteractive([]string{"sh", "-c", "exit 3"}); err != (commandExit{3}) {
		t.Fatalf("exit = %v", err)
	}
	err := runInteractive([]string{"molq-no-such-ssh"})
	if item, ok := err.(*protocol.Error); !ok || item.Kind != "RUNTIME_UNAVAILABLE" {
		t.Fatalf("missing ssh = %v", err)
	}
}
