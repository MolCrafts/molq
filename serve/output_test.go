package serve

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MolCrafts/molq/registry"
)

// tidied waits until molq needs nothing more of the target for any job.
func tidied(t *testing.T, service *Service) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if rows, err := service.Registry.OpenJobs(t.Context()); err == nil && len(rows) == 0 {
			return
		}
	}
	t.Fatal("jobs were never tidied up")
}

func TestAJobLeavesOnlyItsOwnFiles(t *testing.T) {
	interval := queueInterval
	queueInterval = 20 * time.Millisecond
	t.Cleanup(func() { queueInterval = interval })
	service, root := projectService(t)
	t.Cleanup(func() { service.Close() })
	root, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	id := register(t, service, map[string]any{"name": "local", "scheduler": "shell"})
	submit := func(command string) map[string]any {
		spec := argvSpec()
		mapValue(spec["execution"])["units"] = []any{map[string]any{"id": "main", "command": map[string]any{"kind": "shell", "command": command}}}
		return mapValue(call(t, service, "jobs.submit", map[string]any{"cluster": id, "project_root": root, "spec": spec})["ref"])
	}
	text := func(ref map[string]any, params map[string]any) string {
		params["ref"] = ref
		return stringField(call(t, service, "logs.read", params)["text"])
	}
	plain := submit("echo out; echo err >&2; exit 3")
	result := submit(`echo '{}' > response.json`)
	large := submit("head -c 900000 /dev/zero | tr '\\0' x; echo small >&2")
	tidied(t, service)

	left, _ := filepath.Glob(filepath.Join(root, ".molq/jobs/*/*"))
	want := map[string]bool{
		filepath.Join(root, ".molq/jobs", stringField(result["run_id"]), "response.json"): true,
		filepath.Join(root, ".molq/jobs", stringField(large["run_id"]), "stdout"):         true,
	}
	if len(left) != 2 || !want[left[0]] || !want[left[1]] {
		t.Fatalf("files left: %v", left)
	}
	if _, err := os.Stat(filepath.Join(root, ".molq/jobs", stringField(plain["run_id"]))); !os.IsNotExist(err) {
		t.Fatalf("an empty run directory stayed: %v", err)
	}
	if out, err := text(plain, map[string]any{}), text(plain, map[string]any{"stream": "stderr", "offset": 1, "limit": 2}); out != "out\n" || err != "rr" {
		t.Fatalf("output = %q, %q", out, err)
	}
	if tail := text(large, map[string]any{"offset": 899998}); tail != "xx" {
		t.Fatalf("large output = %q", tail)
	}
	if small := text(large, map[string]any{"stream": "stderr"}); small != "small\n" {
		t.Fatalf("stderr = %q", small)
	}
	done := call(t, service, "jobs.get", map[string]any{"ref": plain, "consistency": "live"})["snapshots"].([]map[string]any)[0]
	if done["state"] != "failed" || done["terminal"] != true || *(done["exit_code"].(*int)) != 3 {
		t.Fatalf("snapshot = %#v", done)
	}

	// After its time the record goes, and with it what was too large to keep.
	service.queue.stop()
	retention := jobRetention
	jobRetention = -time.Minute
	defer func() { jobRetention = retention }()
	service.queue.pruned = time.Time{}
	service.queue.prune(t.Context())
	service.queue.calls.Wait()
	if left, _ := filepath.Glob(filepath.Join(root, ".molq/jobs/*/*")); len(left) != 1 || !strings.HasSuffix(left[0], "response.json") {
		t.Fatalf("files after the record: %v", left)
	}
	if _, err := service.Registry.Job(t.Context(), queuePrefix+stringField(plain["run_id"])); !os.IsNotExist(err) {
		t.Fatalf("the record stayed: %v", err)
	}
}

func TestAKilledJobEndsAndAMissingOneKeepsItsFiles(t *testing.T) {
	row := registry.Job{ID: "molq-a", Directory: "/p/.molq/jobs/" + strings.Repeat("a", 32)}
	record := jobRecord{Natives: map[string]nativeIdentity{"7": {ID: "7", Incarnation: "then"}}}
	if live, missing, _ := record.observe(nil, false); live || !missing || len(record.Final) != 0 {
		t.Fatalf("live %v, missing %v", live, missing)
	}
	record.giveUp(row, "failed", "failed")
	if job := record.Final["7"]; job.State != "failed" || job.Incarnation != "then" || job.RawState != "MOLQ_LOST" {
		t.Fatalf("final = %+v", record.Final)
	}
}
