package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/MolCrafts/molq/protocol"
)

func write(t *testing.T, name, text string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestOnlyTheDefaultFileMayBeMissing(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	if file, path, err := Open(""); err != nil || path != DefaultPath() || file.Client.Registry != "" {
		t.Fatalf("%+v, %s, %v", file, path, err)
	}
	missing := filepath.Join(t.TempDir(), "config.json")
	_, _, err := Open(missing)
	failure, ok := err.(*protocol.Error)
	if !ok || failure.Kind != "INVALID_INPUT" || failure.Context["path"] != missing || failure.Context["detail"] == nil {
		t.Fatalf("%#v", err)
	}
}

func TestUnknownFieldsAreMistakes(t *testing.T) {
	for name, text := range map[string]string{
		"client.json":  `{"client": {"regsitry": "r.db"}}`,
		"top.json":     `{"cluster": {}}`,
		"client.yaml":  "client:\n  regsitry: r.db\n",
		"two.json":     `{} {}`,
		"text.json":    `client: {}`,
		"settings.yml": "settings:\n  gpu_budget: 1\n",
	} {
		_, _, err := Open(write(t, name, text))
		if failure, ok := err.(*protocol.Error); !ok || failure.Kind != "INVALID_INPUT" {
			t.Errorf("%s: %v", name, err)
		}
	}
	for name, text := range map[string]string{"empty.yaml": "", "full.json": `{"serve": {"port": 1}, "client": {"watch": {"interval": 2}}}`} {
		if _, _, err := Open(write(t, name, text)); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestPathsMayStartAtHome(t *testing.T) {
	t.Setenv("HOME", "/home/me")
	file, _, err := Open(write(t, "config.json", `{"client": {"registry": "~/r.db", "executable": "/opt/molq"}}`))
	if err != nil || file.Client.Registry != "/home/me/r.db" || file.Client.Executable != "/opt/molq" {
		t.Fatalf("%+v, %v", file.Client, err)
	}
}
