package main

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/MolCrafts/molq/client"
)

func TestWatchStartsANewSessionWhenItsServeHasEnded(t *testing.T) {
	binary, err := clientExecutable()
	if err != nil {
		t.Fatal(err)
	}
	broken := client.Options{Executable: "git", Registry: filepath.Join(t.TempDir(), "registry.db")}
	watching := &session{options: broken, wire: client.New(broken)}
	defer func() { _ = watching.wire.Close() }()
	if _, err := watching.CallContext(context.Background(), "clusters.list", map[string]any{}); err == nil || !watching.wire.Closed() {
		t.Fatalf("%v", err)
	}
	watching.options.Executable = binary
	if _, err := watching.CallContext(context.Background(), "clusters.list", map[string]any{}); err != nil {
		t.Fatal(err)
	}
}
