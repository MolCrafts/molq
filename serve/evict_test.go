package serve

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/MolCrafts/molq/scheduler"
)

// closingScheduler records Close so eviction can be observed.
type closingScheduler struct {
	scheduler.Scheduler
	closed chan string
	name   string
}

func (c *closingScheduler) Close() error {
	c.closed <- c.name
	return nil
}

func TestClusterMutationClosesOnlyThatClustersScheduler(t *testing.T) {
	service, err := Open(filepath.Join(t.TempDir(), "registry.db"))
	if err != nil {
		t.Fatal(err)
	}
	closed := make(chan string, 8)
	ids := map[string]string{}
	for _, name := range []string{"updated", "removed", "untouched"} {
		registered, err := service.Call("clusters.register", map[string]any{"name": name, "scheduler": "shell"})
		if err != nil {
			t.Fatal(err)
		}
		id := registered.(map[string]any)["id"].(string)
		ids[name] = id
		service.schedulers[id] = &closingScheduler{closed: closed, name: name}
	}
	if _, err := service.Call("clusters.update", map[string]any{
		"cluster": "updated", "expected_revision": 1,
		"definition": map[string]any{"name": "updated", "scheduler": "shell", "defaults": map[string]any{"scheduling": map[string]any{"name": "x"}}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Call("clusters.remove", map[string]any{"cluster": "removed", "expected_revision": 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Call("clusters.register", map[string]any{"name": "added", "scheduler": "shell"}); err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for range 2 {
		select {
		case name := <-closed:
			got[name] = true
		case <-time.After(5 * time.Second):
			t.Fatalf("closed so far: %v", got)
		}
	}
	if !got["updated"] || !got["removed"] {
		t.Fatalf("closed = %v, want updated and removed", got)
	}
	service.mu.Lock()
	_, kept := service.schedulers[ids["untouched"]].(*closingScheduler)
	_, stale := service.schedulers[ids["updated"]]
	service.mu.Unlock()
	if !kept || stale {
		t.Fatalf("cache after mutations: untouched kept=%v, updated still cached=%v", kept, stale)
	}
	select {
	case name := <-closed:
		t.Fatalf("unrelated scheduler %q was closed", name)
	case <-time.After(100 * time.Millisecond):
	}
	service.schedulers = map[string]scheduler.Scheduler{}
	_ = service.Close()
}
