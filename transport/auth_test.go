package transport

import (
	"context"
	"github.com/MolCrafts/molq/protocol"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSSHCommandUsesConfiguredControlPath(t *testing.T) {
	requirePOSIX(t)
	dir := t.TempDir()
	script := "#!/bin/sh\nif [ \"$1\" = \"-G\" ]; then printf 'hostname arrhenius\\ncontrolmaster auto\\ncontrolpath /tmp/user-socket\\n'; exit 0; fi\nprintf '%s\\n' \"$@\"\nexit 0\n"
	if err := os.WriteFile(filepath.Join(dir, "ssh"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	args, err := (SSH{Alias: "Arrhenius"}).Command()
	if err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(args, " ")
	if strings.Contains(joined, "ControlPath=") || strings.Contains(joined, "ControlMaster=") {
		t.Fatalf("overrode the user master: %v", args)
	}
	if !strings.Contains(joined, "BatchMode=yes") {
		t.Fatalf("args = %v", args)
	}
}

func TestSSHByAddressKeepsHostKeysPerOpening(t *testing.T) {
	requirePOSIX(t)
	t.Setenv("TMPDIR", t.TempDir())
	command := func(opening string) string {
		target := Create(map[string]any{"kind": "ssh", "opening": opening, "connection": map[string]any{
			"host": "10.0.0.1", "port": float64(31326), "user": "root", "identity_file": "/keys/molq"}}).(SSH)
		if target.Destination() != "10.0.0.1" {
			t.Fatalf("destination = %q", target.Destination())
		}
		args, err := target.Command()
		if err != nil {
			t.Fatal(err)
		}
		return strings.Join(args, " ")
	}
	first := command("a")
	for _, want := range []string{"-p 31326", "-l root", "-i /keys/molq", "BatchMode=yes", "StrictHostKeyChecking=accept-new", "ControlPath="} {
		if !strings.Contains(first, want) {
			t.Errorf("%q lacks %q", first, want)
		}
	}
	if first != command("a") || first == command("b") {
		t.Fatal("the connection must be shared within one opening and only there")
	}
}

func TestControlPathFitsASocket(t *testing.T) {
	requirePOSIX(t)
	for _, dir := range []string{"/var/folders/vb/9xk2l5p93qn8w3s0c4t7y6mr0000gn/T/", "/" + strings.Repeat("long/", 40)} {
		t.Setenv("TMPDIR", dir)
		path := filepath.Join(controlDirectory(), destinationKey("host")[:socketNameLength]) + ".0123456789abcdef"
		if len(path) > 103 {
			t.Errorf("%d bytes: %s", len(path), path)
		}
		if strings.HasPrefix(dir, "/var") != strings.HasPrefix(path, dir) {
			t.Errorf("%s for TMPDIR=%s", path, dir)
		}
	}
}

func TestUnknownTransportIsNeverThisHost(t *testing.T) {
	for _, definition := range []map[string]any{nil, {"kind": "lifecycle"}} {
		if _, err := Create(definition).Run(context.Background(), []string{"true"}, time.Second, nil, false); err == nil {
			t.Fatalf("%v ran on this host", definition)
		}
	}
}

func TestRunReportsAuthenticationDiagnostic(t *testing.T) {
	requirePOSIX(t)
	dir := t.TempDir()
	script := "#!/bin/sh\nif [ \"$1\" = \"-G\" ]; then exit 0; fi\necho 'Permission denied (keyboard-interactive).' >&2\nexit 255\n"
	if err := os.WriteFile(filepath.Join(dir, "ssh"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	_, err := (SSH{Alias: "Arrhenius"}).Run(context.Background(), []string{"squeue", "--me"}, time.Second, nil, false)
	failure, ok := err.(*protocol.Error)
	if !ok || failure.Kind != "AUTH_REQUIRED" {
		t.Fatalf("err=%v", err)
	}
	diagnostic, _ := failure.Context["diagnostic"].(string)
	if !strings.Contains(diagnostic, "keyboard-interactive") {
		t.Fatalf("diagnostic = %q", diagnostic)
	}
}

func TestAuthenticateUsesPrivateHelperAndSharedConnection(t *testing.T) {
	requirePOSIX(t)
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	t.Setenv("SSH_ASKPASS", "") // The fake ssh takes one for the helper of molq.
	bin := filepath.Join(dir, "bin")
	if err := os.Mkdir(bin, 0o700); err != nil {
		t.Fatal(err)
	}
	log := filepath.Join(dir, "arguments")
	script := "#!/bin/sh\nif [ \"$1\" = \"-G\" ]; then exit 0; fi\nprintf '%s\\n' \"$@\" >> '" + log + "'\nif [ -n \"$SSH_ASKPASS\" ]; then [ \"$(\"$SSH_ASKPASS\")\" = 123456 ] || { echo 'Permission denied (keyboard-interactive)' >&2; exit 255; }; fi\n"
	if err := os.WriteFile(filepath.Join(bin, "ssh"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	ssh := SSH{Alias: "fixture"}
	if err := ssh.Authenticate(context.Background(), "123456"); err != nil {
		t.Fatal(err)
	}
	if _, err := ssh.Run(context.Background(), []string{"true"}, fileHelperTimeout, nil, false); err != nil {
		t.Fatal(err)
	}
	args, err := os.ReadFile(log)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(args), "123456") {
		t.Fatal("response leaked into argv")
	}
	paths := []string{}
	for _, line := range strings.Split(string(args), "\n") {
		if strings.HasPrefix(line, "ControlPath=") {
			paths = append(paths, line)
		}
	}
	if len(paths) != 2 || paths[0] != paths[1] {
		t.Fatalf("different control paths: %v", paths)
	}
	matches, _ := filepath.Glob(filepath.Join(dir, "molq-auth-*"))
	if len(matches) != 0 {
		t.Fatalf("authentication resources leaked: %v", matches)
	}
	if err := ssh.Authenticate(context.Background(), "bad"); err == nil {
		t.Fatal("rejected response reported success")
	}
}

func TestAuthenticationTimeoutAndDisconnectedWrite(t *testing.T) {
	requirePOSIX(t)
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	binary := filepath.Join(dir, "ssh")
	if err := os.WriteFile(binary, []byte("#!/bin/sh\nif [ \"$1\" = \"-G\" ]; then exit 0; fi\nsleep 5\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	err := (SSH{Alias: "fixture"}).Authenticate(ctx, "123456")
	failure, ok := err.(*protocol.Error)
	if !ok || failure.Kind != "CONNECTION_TIMEOUT" {
		t.Fatalf("timeout was conflated: %v", err)
	}
	matches, _ := filepath.Glob(filepath.Join(dir, "molq-auth-*"))
	if len(matches) != 0 {
		t.Fatalf("helpers leaked: %v", matches)
	}
	if err := os.WriteFile(binary, []byte("#!/bin/sh\necho 'connection reset' >&2\nexit 255\n"), 0700); err != nil {
		t.Fatal(err)
	}
	err = (SSH{Alias: "fixture"}).Write(context.Background(), "/tmp/file", []byte("payload"), nil)
	failure, ok = err.(*protocol.Error)
	if !ok || failure.Outcome != "unknown" {
		t.Fatalf("write uncertainty lost: %v", err)
	}
}

func TestAuthenticationPreservesBoundedDiagnosticWithoutResponse(t *testing.T) {

	requirePOSIX(t)
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	script := "#!/bin/sh\nif [ \"$1\" = \"-G\" ]; then exit 0; fi\nresponse=$(\"$SSH_ASKPASS\")\nprintf 'unix_listener failed: %s\\n' \"$response\" >&2\nhead -c 4096 /dev/zero | tr '\\000' x >&2\nexit 255\n"
	if err := os.WriteFile(filepath.Join(dir, "ssh"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	err := (SSH{Alias: "fixture"}).Authenticate(context.Background(), "sensitive-response")
	failure, ok := err.(*protocol.Error)
	if !ok || failure.Kind != "TRANSPORT_UNAVAILABLE" {
		t.Fatalf("unexpected error: %v", err)
	}
	diagnostic, ok := failure.Context["diagnostic"].(string)
	if !ok || !strings.Contains(diagnostic, "unix_listener failed") {
		t.Fatal("connection diagnostic was discarded")
	}
	if len(diagnostic) > 2048 || strings.Contains(diagnostic, "sensitive-response") {
		t.Fatal("diagnostic exceeded its bound or exposed the response")
	}
}
