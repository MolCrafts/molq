package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestProjectBindingsRoundTripAndNearestAncestor(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	binding := map[string]any{"defaults": map[string]any{"scheduling": map[string]any{"account": "chem"}}, "note": "PI grant"}
	if _, err := store.SetProject("c1", "/home/u/proj", binding); err != nil {
		t.Fatal(err)
	}
	if _, err := store.SetProject("c1", "/home/u/proj/sub", map[string]any{"defaults": map[string]any{"scheduling": map[string]any{"account": "sub"}}}); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	matched, defaults := reopened.ProjectDefaults("c1", "/home/u/proj/a/b")
	if matched != "/home/u/proj" || defaults["scheduling"].(map[string]any)["account"] != "chem" {
		t.Fatalf("matched=%q defaults=%v", matched, defaults)
	}
	if matched, _ := reopened.ProjectDefaults("c1", "/home/u/proj/sub/x"); matched != "/home/u/proj/sub" {
		t.Fatalf("nearest = %q", matched)
	}
	if matched, _ := reopened.ProjectDefaults("c2", "/home/u/proj"); matched != "" {
		t.Fatalf("other cluster matched %q", matched)
	}
	if listed := reopened.Projects(""); len(listed) != 2 || listed[0]["path"] != "/home/u/proj" || listed[0]["note"] != "PI grant" {
		t.Fatalf("listed=%v", listed)
	}
	if result, err := reopened.RemoveProject("c1", "/home/u/proj"); err != nil || result["removed"] != true {
		t.Fatalf("remove=%v err=%v", result, err)
	}
	if result, _ := reopened.RemoveProject("c1", "/home/u/proj"); result["removed"] != false {
		t.Fatalf("second remove=%v", result)
	}
}

func TestProjectBindingRejectsInvalidInput(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "config.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"relative", "/a/../b", "/"} {
		if _, err := store.SetProject("c1", name, map[string]any{"defaults": map[string]any{}}); err == nil {
			t.Fatalf("accepted path %q", name)
		}
	}
	if _, err := store.SetProject("c1", "/p", map[string]any{"defaults": map[string]any{"scheduling": map[string]any{"bogus": 1}}}); err == nil {
		t.Fatal("accepted invalid defaults")
	}
}

func TestInvalidProjectsSectionKeepsFileUnloaded(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(`{"projects":{"c1":{"relative":{"defaults":{}}}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(path); err == nil {
		t.Fatal("expected invalid projects rejection")
	}
}

func TestPresetNoteClusterAndRemove(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "config.json"))
	if err != nil {
		t.Fatal(err)
	}
	value := map[string]any{"resources": map[string]any{"tasks": 1}, "note": "GPU build is 3x faster", "cluster": "c1"}
	if _, err := store.Set("presets", "lammps-gpu", value); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Set("presets", "bad", map[string]any{"note": ""}); err == nil {
		t.Fatal("accepted empty note")
	}
	if result, err := store.Remove("presets", "lammps-gpu"); err != nil || result["removed"] != true {
		t.Fatalf("remove=%v err=%v", result, err)
	}
	if got, _ := store.Get("presets", "lammps-gpu"); got["value"] != nil {
		t.Fatalf("still present: %v", got)
	}
	if _, err := store.Remove("settings", "cache_max_age"); err == nil {
		t.Fatal("removed a setting")
	}
}

func TestSaveWritesOnlyNonEmptyNamespaces(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Set("presets", "p", map[string]any{"note": "n"}); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if want := "{\n  \"presets\": {\n    \"p\": {\n      \"note\": \"n\"\n    }\n  }\n}\n"; string(body) != want {
		t.Fatalf("file = %s", body)
	}
}
