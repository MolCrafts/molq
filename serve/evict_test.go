package serve

import (
	"path/filepath"
	"testing"

	"github.com/MolCrafts/molq/scheduler"
)

func TestClusterMutationReplacesOnlyThatClustersScheduler(t *testing.T) {
	service, err := Open(filepath.Join(t.TempDir(), "registry.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	ids := map[string]string{}
	for _, name := range []string{"updated", "removed", "untouched"} {
		registered, err := service.Call("clusters.register", map[string]any{"name": name, "scheduler": "shell"})
		if err != nil {
			t.Fatal(err)
		}
		ids[name] = registered.(map[string]any)["id"].(string)
		service.schedulers[ids[name]] = &blockingScheduler{job: scheduler.Job{NativeID: name}}
	}
	for method, params := range map[string]map[string]any{
		"clusters.update": {"cluster": "updated", "expected_revision": 1, "definition": map[string]any{
			"name": "updated", "scheduler": "shell", "defaults": map[string]any{"scheduling": map[string]any{"name": "x"}}}},
		"clusters.remove":   {"cluster": "removed", "expected_revision": 1},
		"clusters.register": {"name": "added", "scheduler": "shell"},
	} {
		if _, err := service.Call(method, params); err != nil {
			t.Fatal(method, err)
		}
	}
	for name, want := range map[string]bool{"updated": false, "removed": false, "untouched": true} {
		if _, kept := service.schedulers[ids[name]]; kept != want {
			t.Errorf("%s: binding kept = %v, want %v", name, kept, want)
		}
	}
}
