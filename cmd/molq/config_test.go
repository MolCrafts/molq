package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/MolCrafts/molq/protocol"
)

func TestConnectionOptionsGoBeforeTheFile(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	path := filepath.Join(t.TempDir(), "config.json")
	body := `{"client":{"endpoint":"http://file","token":"file","registry":"/file.db","executable":"/file/molq"}}`
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	options, _, err := connect(map[string][]string{"--config": {path}, "--endpoint": {"http://flag"}})
	if err != nil {
		t.Fatal(err)
	}
	if options.Endpoint != "http://flag" || options.Token != "file" || options.Registry != "/file.db" ||
		options.Executable != "/file/molq" || options.Config != path {
		t.Fatalf("%+v", options)
	}
	// The default file may be absent, so its name is not passed on.
	options, _, err = connect(nil)
	if bundled, _ := clientExecutable(); err != nil || options.Config != "" || options.Executable != bundled {
		t.Fatalf("%+v, %v", options, err)
	}
}

func TestAMissingConfigurationIsAnErrorForEveryCommand(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "config.json")
	for _, args := range [][]string{
		{"cluster", "list"}, {"serve", "--stdio"}, {"watch", "--once"}, {"ping"}, {"rpc", "clusters.list"},
	} {
		err := run(append(args, "--config", missing))
		if failure, ok := err.(*protocol.Error); !ok || failure.Kind != "INVALID_INPUT" || failure.Context["path"] != missing {
			t.Errorf("%v: %v", args, err)
		}
	}
}
