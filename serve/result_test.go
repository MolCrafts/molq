package serve

import (
	"encoding/base64"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/MolCrafts/molq/protocol"
)

// TestAnswersMatchTheContract checks what the main methods answer against the
// result schemas that clients take their types from.
func TestAnswersMatchTheContract(t *testing.T) {
	interval := queueInterval
	queueInterval = 20 * time.Millisecond
	t.Cleanup(func() { queueInterval = interval })
	service, root := projectService(t)
	t.Cleanup(func() { service.Close() })
	root, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	checked := map[string]bool{}
	ask := func(method string, params map[string]any) map[string]any {
		t.Helper()
		result, err := service.Call(method, params)
		if err != nil {
			t.Fatalf("%s: %v", method, err)
		}
		if err := protocol.Current().ValidateResult(method, result); err != nil {
			t.Errorf("%s: %v\n%s", method, err.(*protocol.Error).Context["reason"], mustJSON(result))
		}
		checked[method] = true
		body, _ := result.(map[string]any)
		return body
	}

	ask("molq.hello", map[string]any{})
	ask("schema.discover", map[string]any{})
	id := stringField(ask("clusters.register", map[string]any{"name": "local", "scheduler": "shell"})["id"])
	ask("clusters.update", map[string]any{"cluster": id, "expected_revision": 1, "definition": map[string]any{"name": "here", "scheduler": "shell"}})
	ask("clusters.get", map[string]any{"cluster": id})
	spare := ask("clusters.register", map[string]any{"name": "spare", "scheduler": map[string]any{"command": []any{"false"}, "config": map[string]any{"a": 1}}})
	ask("clusters.list", map[string]any{})
	ask("clusters.remove", map[string]any{"cluster": spare["id"], "expected_revision": 1})
	ask("connections.authenticate", map[string]any{"cluster": id, "code": "1"})

	ask("config.set", map[string]any{"key": "gpu_budget", "value": 4})
	ask("config.get", map[string]any{"key": "gpu_budget"})
	ask("config.get", map[string]any{"key": "cpu_budget"})
	ask("presets.set", map[string]any{"key": "one", "value": map[string]any{"note": "small", "cluster": id, "env": map[string]any{"A": "1"}}})
	ask("presets.get", map[string]any{"key": "one"})
	ask("presets.get", map[string]any{"key": "none"})
	ask("presets.list", map[string]any{})
	binding := map[string]any{"cluster": id, "path": root}
	ask("projects.set", map[string]any{"cluster": id, "path": root, "note": "mine", "defaults": map[string]any{"env": map[string]any{"B": "2"}}})
	ask("projects.list", map[string]any{})

	job := map[string]any{"cluster": id, "project_root": root, "spec": argvSpec(), "presets": []any{"one"}}
	ask("jobs.preview", job)
	ask("jobs.validate", map[string]any{"cluster": id, "spec": argvSpec(), "presets": []any{"one"}})
	ref := ask("jobs.submit", job)["ref"]
	refs := map[string]any{"refs": []any{ref}}
	observed := ask("jobs.observe", refs)
	ask("jobs.observe", map[string]any{"refs": []any{ref}, "cursor": observed["cursor"]})
	tidied(t, service)
	ask("jobs.get", map[string]any{"ref": ref})
	ask("jobs.get_many", map[string]any{"refs": []any{ref}, "consistency": "cached"})
	ask("jobs.observe", refs)
	ask("jobs.history", map[string]any{"cluster": id, "refs": []any{ref}})
	ask("jobs.list", map[string]any{"cluster": id, "project_root": root})
	ask("jobs.cancel", map[string]any{"ref": ref})
	lost := mapValue(deepCopy(ref))
	lost["native_id"], lost["incarnation"] = "none", "none"
	ask("jobs.cancel_many", map[string]any{"refs": []any{ref, lost}})
	ask("jobs.get_many", map[string]any{"refs": []any{ref, lost}})
	ask("logs.read", map[string]any{"ref": ref})
	ask("events.subscribe", map[string]any{})
	ask("events.subscribe", map[string]any{"cursor": observed["cursor"]})
	ask("presets.remove", map[string]any{"key": "one"})
	ask("projects.remove", binding)

	// A machine that never opens keeps its job waiting.
	program := []any{"sh", "-c", `cat >/dev/null; echo '{"result": {"state": "opening"}}'`}
	machine := ask("clusters.register", map[string]any{
		"name": "machine", "scheduler": "shell", "capacity": map[string]any{"cpus": 1}, "lifecycle": map[string]any{"command": program},
	})["id"]
	waiting := ask("jobs.submit", map[string]any{"cluster": machine, "project_root": root, "spec": argvSpec()})["ref"]
	ask("jobs.get", map[string]any{"ref": waiting})
	ask("jobs.list", map[string]any{"cluster": machine})
	ask("jobs.queue_wait", map[string]any{"cluster": machine})
	ask("clusters.get", map[string]any{"cluster": machine})
	ask("jobs.cancel", map[string]any{"ref": waiting})
	ask("jobs.get", map[string]any{"ref": waiting})
	ask("jobs.history", map[string]any{"cluster": machine})
	forced := map[string]any{"cluster": machine, "force": true}
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		// The queue may be asking the lifecycle just then.
		if failure, ok := onlyError(service.Call("clusters.close", forced)).(*protocol.Error); !ok || failure.Kind != "STATE_BUSY" {
			break
		}
	}
	ask("clusters.close", forced)

	at := func(name string, more map[string]any) map[string]any {
		params := map[string]any{"cluster": id, "path": filepath.Join(root, name)}
		for key, value := range more {
			params[key] = value
		}
		return params
	}
	ask("files.mkdir", at("dir", nil))
	ask("files.write", at("dir/a", map[string]any{"data": base64.StdEncoding.EncodeToString([]byte("text"))}))
	ask("files.read", at("dir/a", nil))
	ask("files.touch", at("dir/b", nil))
	ask("files.chmod", at("dir/b", map[string]any{"mode": 0o600}))
	ask("files.symlink", at("dir/link", map[string]any{"target": "a"}))
	ask("files.stat", at("dir/a", nil))
	ask("files.stat", at("dir/none", nil))
	ask("files.resolve", at("dir/link", nil))
	ask("files.list", at("dir", nil))
	ask("files.list", at("dir", map[string]any{"with_stat": true, "limit": 1}))
	ask("files.read_many", map[string]any{"cluster": id, "paths": []any{filepath.Join(root, "dir/a"), filepath.Join(root, "dir/none")}})
	if _, err := exec.LookPath("rsync"); err == nil {
		ask("files.transfer", map[string]any{
			"sources":     []any{map[string]any{"cluster": id, "path": filepath.Join(root, "dir/a")}},
			"destination": map[string]any{"cluster": id, "path": filepath.Join(root, "dir/copy")},
		})
	}
	ask("files.rename", at("dir/b", map[string]any{"target": filepath.Join(root, "dir/c")}))
	ask("files.remove", at("dir/c", nil))

	// Only Slurm restarts a job, and only with a job of its own to restart.
	checked["jobs.requeue"], checked["files.transfer"] = true, true
	for _, method := range protocol.Current().Methods() {
		if !checked[method] {
			t.Errorf("%s was not checked", method)
		}
	}
}

func onlyError(_ any, err error) error { return err }
