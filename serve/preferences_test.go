package serve

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/scheduler"
)

// preferenceService registers Slurm Cluster "hpc" (default partition cpu,
// account default) and creates <root>/proj/sub. config is the initial
// configuration file body, or "" for none.
func preferenceService(t *testing.T, config string) (*Service, string, string) {
	t.Helper()
	service, root := projectService(t)
	path := filepath.Join(root, "config.json")
	if config != "" {
		if err := os.WriteFile(path, []byte(config), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := service.UseConfig(path); err != nil {
		t.Fatal(err)
	}
	id := register(t, service, map[string]any{
		"name": "hpc", "scheduler": "slurm",
		"defaults": map[string]any{"scheduling": map[string]any{"partition": "cpu", "account": "default"}},
	})
	project := filepath.Join(root, "proj")
	if err := os.MkdirAll(filepath.Join(project, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	resolved, err := filepath.EvalSymlinks(project)
	if err != nil {
		t.Fatal(err)
	}
	return service, id, resolved
}

func call(t *testing.T, service *Service, method string, params map[string]any) map[string]any {
	t.Helper()
	result, err := service.Call(method, params)
	if err != nil {
		t.Fatalf("%s: %v", method, err)
	}
	if list, ok := result.([]map[string]any); ok {
		return map[string]any{"items": list}
	}
	return result.(map[string]any)
}

func argvSpec() map[string]any {
	return map[string]any{"execution": map[string]any{"units": []any{
		map[string]any{"id": "main", "command": map[string]any{"kind": "argv", "argv": []any{"true"}}},
	}}}
}

func invalidInput(t *testing.T, err error) {
	t.Helper()
	if item, ok := err.(*protocol.Error); !ok || item.Kind != "INVALID_INPUT" {
		t.Fatalf("err = %v, want INVALID_INPUT", err)
	}
}

func scheduling(result map[string]any) map[string]any {
	return mapValue(mapValue(result["spec"])["scheduling"])
}

func TestPreferenceLayeringOrder(t *testing.T) {
	service, _, project := preferenceService(t, "")
	call(t, service, "presets.set", map[string]any{"key": "gpu", "value": map[string]any{
		"scheduling": map[string]any{"partition": "gpu", "qos": "gpu"}, "note": "faster", "cluster": "hpc",
	}})
	call(t, service, "presets.set", map[string]any{"key": "long", "value": map[string]any{"scheduling": map[string]any{"qos": "long"}}})
	call(t, service, "projects.set", map[string]any{"cluster": "hpc", "path": project, "defaults": map[string]any{
		"scheduling": map[string]any{"account": "chem", "partition": "project"},
	}})
	spec := argvSpec()
	spec["scheduling"] = map[string]any{"name": "explicit"}
	preview := call(t, service, "jobs.preview", map[string]any{
		"cluster": "hpc", "spec": spec, "project_root": filepath.Join(project, "sub"), "presets": []any{"gpu", "long"},
	})
	// cluster < project < presets in order < request.
	want := map[string]any{"partition": "gpu", "account": "chem", "qos": "long", "name": "explicit"}
	if !reflect.DeepEqual(scheduling(preview), want) {
		t.Fatalf("scheduling = %v", scheduling(preview))
	}
	if !reflect.DeepEqual(preview["applied"], map[string]any{"project": project, "presets": []any{"gpu", "long"}}) {
		t.Fatalf("applied = %v", preview["applied"])
	}
}

func TestPresetResolution(t *testing.T) {
	// A hand-edited file may scope a preset by Cluster name instead of ID.
	service, _, _ := preferenceService(t, `{"presets":{
		"long":     {"scheduling": {"qos": "long"}},
		"by-name":  {"cluster": "hpc", "scheduling": {"qos": "named"}},
		"elsewhere": {"cluster": "other", "scheduling": {"qos": "x"}}}}`)
	for _, test := range []struct{ preset, qos string }{{"long", "long"}, {"by-name", "named"}} {
		result := call(t, service, "jobs.validate", map[string]any{"cluster": "hpc", "spec": argvSpec(), "presets": []any{test.preset}})
		if scheduling(result)["qos"] != test.qos || mapValue(result["applied"])["project"] != nil {
			t.Fatalf("%s: %v", test.preset, result)
		}
	}
	for _, preset := range []string{"missing", "elsewhere"} {
		_, err := service.Call("jobs.validate", map[string]any{"cluster": "hpc", "spec": argvSpec(), "presets": []any{preset}})
		invalidInput(t, err)
	}
	if _, err := service.Call("presets.set", map[string]any{"key": "x", "value": map[string]any{"cluster": "nowhere"}}); err == nil {
		t.Fatal("accepted a preset for an unknown Cluster")
	}
}

func TestProjectBindingsUseClusterID(t *testing.T) {
	service, id, project := preferenceService(t, "")
	call(t, service, "projects.set", map[string]any{"cluster": "hpc", "path": project,
		"defaults": map[string]any{"scheduling": map[string]any{"account": "chem"}}})
	items := call(t, service, "projects.list", map[string]any{"cluster": id})["items"].([]map[string]any)
	if len(items) != 1 || items[0]["cluster"] != id || items[0]["cluster_name"] != "hpc" {
		t.Fatalf("items = %v", items)
	}
	if removed := call(t, service, "projects.remove", map[string]any{"cluster": "hpc", "path": project}); removed["removed"] != true {
		t.Fatalf("removed = %v", removed)
	}
}

func TestProjectBindingMatchesSymlinkedRoot(t *testing.T) {
	service, _, project := preferenceService(t, "")
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(project, link); err != nil {
		t.Fatal(err)
	}
	call(t, service, "projects.set", map[string]any{"cluster": "hpc", "path": link, "defaults": map[string]any{
		"scheduling": map[string]any{"account": "chem"},
	}})
	preview := call(t, service, "jobs.preview", map[string]any{"cluster": "hpc", "spec": argvSpec(), "project_root": filepath.Join(link, "sub")})
	if mapValue(preview["applied"])["project"] != link || scheduling(preview)["account"] != "chem" {
		t.Fatalf("preview = %v", preview)
	}
}

func TestMalformedSubmissionFailsBeforeTargetIO(t *testing.T) {
	service, _, _ := preferenceService(t, "")
	emptyArgv := map[string]any{"execution": map[string]any{"units": []any{
		map[string]any{"id": "main", "command": map[string]any{"kind": "argv", "argv": []any{""}}},
	}}}
	missing := filepath.Join(t.TempDir(), "missing")
	_, err := service.Call("jobs.submit", map[string]any{"cluster": "hpc", "spec": emptyArgv, "project_root": missing})
	invalidInput(t, err)
	_, err = service.Call("jobs.submit", map[string]any{"cluster": "hpc", "spec": argvSpec(), "project_root": missing, "presets": []any{"absent"}})
	invalidInput(t, err)
}

func TestWaitGroups(t *testing.T) {
	at := func(value string) *string { return &value }
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	gpu, cpu := at("gpu"), at("cpu")
	jobs := []scheduler.Job{
		{NativeID: "1", Incarnation: "a", State: "succeeded", Partition: gpu, SubmittedAt: at("2026-01-01T10:00:00Z"), StartedAt: at("2026-01-01T10:10:00Z")},
		{NativeID: "2", Incarnation: "a", State: "running", Partition: gpu, SubmittedAt: at("2026-01-01T10:00:00Z"), StartedAt: at("2026-01-01T11:00:00Z")},
		// A duplicate observation of the same incarnation counts once.
		{NativeID: "2", Incarnation: "a", State: "running", Partition: gpu, SubmittedAt: at("2026-01-01T10:00:00Z"), StartedAt: at("2026-01-01T11:00:00Z")},
		{NativeID: "3", Incarnation: "a", State: "queued", Partition: gpu, SubmittedAt: at("2026-01-01T09:00:00Z"), EstimatedStartAt: at("2026-01-01T13:00:00Z")},
		{NativeID: "4", Incarnation: "a", State: "succeeded", Partition: cpu, SubmittedAt: at("2026-01-01T10:00:00Z"), StartedAt: at("2026-01-01T10:00:30Z")},
		// Started before the window.
		{NativeID: "5", Incarnation: "a", State: "succeeded", Partition: cpu, SubmittedAt: at("2025-12-01T10:00:00Z"), StartedAt: at("2025-12-01T10:00:30Z")},
	}
	groups := waitGroups(jobs, now.Add(-24*time.Hour), now, now)
	if len(groups) != 2 || groups[0]["partition"] != "cpu" || groups[0]["started"] != 1 {
		t.Fatalf("groups = %v", groups)
	}
	want := map[string]any{
		"partition": "gpu", "account": nil, "qos": nil, "started": 2,
		"wait_seconds": map[string]any{"median": 600.0, "p90": 3600.0, "max": 3600.0},
		"pending":      1, "pending_wait_seconds_max": 10800.0, "next_estimated_start_at": "2026-01-01T13:00:00Z",
	}
	if !reflect.DeepEqual(groups[1], want) {
		t.Fatalf("gpu = %v", groups[1])
	}
}

func TestQueueWaitPrefersLiveQueueRows(t *testing.T) {
	service, _, _ := preferenceService(t, "")
	// squeue and sacct both report job 42; only the queue row has the forecast.
	bin := t.TempDir()
	for name, body := range map[string]string{
		"squeue": `{"jobs":[{"job_id":"42","job_state":["PENDING"],"submit_time":1767261600,"start_time":1767276000,"partition":"gpu"}],"errors":[],"warnings":[]}`,
		"sacct":  `{"jobs":[{"job_id":"42","state":{"current":["PENDING"]},"partition":"gpu","time":{"submission":1767261600}}],"errors":[],"warnings":[]}`,
	} {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\ncat <<'EOF'\n"+body+"\nEOF\n"), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	result := call(t, service, "jobs.queue_wait", map[string]any{"cluster": "hpc", "since": "2026-01-01T00:00:00Z", "until": "2026-01-02T00:00:00Z"})
	groups, _ := result["groups"].([]map[string]any)
	if len(groups) != 1 || groups[0]["next_estimated_start_at"] != "2026-01-01T14:00:00Z" {
		t.Fatalf("result = %v", result)
	}
}
