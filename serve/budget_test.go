package serve

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/registry"
)

func gpuJob(gpus int) map[string]any {
	spec := map[string]any{"execution": map[string]any{
		"units": []any{map[string]any{"id": "main", "command": map[string]any{"kind": "argv", "argv": []any{"true"}}}},
	}}
	if gpus > 0 {
		spec["resources"] = map[string]any{"accelerators": []any{map[string]any{"kind": "gpu", "quantity": gpus, "scope": "per_node"}}}
	}
	return spec
}

type budgetFixture struct {
	*testing.T
	service *Service
	state   string
	project string
}

// newBudgetFixture opens a service with two Clusters whose jobs live in
// files, so a test can end one.
func newBudgetFixture(t *testing.T, settings string) *budgetFixture {
	t.Helper()
	interval, settle := queueInterval, settleTime
	queueInterval, settleTime = 20*time.Millisecond, 0
	root := t.TempDir()
	service, err := Open(filepath.Join(root, "registry.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		service.Close()
		queueInterval, settleTime = interval, settle
	})
	f := &budgetFixture{T: t, service: service, state: filepath.Join(root, "jobs"), project: filepath.Join(root, "project")}
	for _, folder := range []string{f.state, f.project} {
		if err := os.Mkdir(folder, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	f.set(settings)
	for _, name := range []string{"one", "two"} {
		f.call("clusters.register", map[string]any{"name": name, "scheduler": "slurm"})
	}
	f.attach()
	return f
}

// set stores runtime settings given as a JSON object.
func (f *budgetFixture) set(settings string) {
	f.Helper()
	var values map[string]any
	if err := json.Unmarshal([]byte(settings), &values); err != nil {
		f.Fatal(err)
	}
	for key, value := range values {
		f.call("config.set", map[string]any{"key": key, "value": value})
	}
}

// attach gives the service the Schedulers of the fixture's Clusters.
func (f *budgetFixture) attach() {
	f.Helper()
	for _, name := range []string{"one", "two"} {
		_, item, err := f.service.cluster(name)
		if err != nil {
			f.Fatal(err)
		}
		item.Scheduler = fileScheduler{state: f.state, cluster: name}
	}
}

func (f *budgetFixture) call(method string, params map[string]any) map[string]any {
	f.Helper()
	result, err := f.service.Call(method, params)
	if err != nil {
		f.Fatalf("%s: %v", method, err)
	}
	return mapValue(result)
}

func (f *budgetFixture) submit(cluster string, spec map[string]any, key string) map[string]any {
	f.Helper()
	params := map[string]any{"cluster": cluster, "spec": spec, "project_root": f.project}
	if key != "" {
		params["request_key"] = key
	}
	return mapValue(f.call("jobs.submit", params)["ref"])
}

func (f *budgetFixture) snapshot(ref map[string]any) map[string]any {
	f.Helper()
	return f.call("jobs.get", map[string]any{"ref": ref, "consistency": "live"})["snapshots"].([]map[string]any)[0]
}

func (f *budgetFixture) await(ref map[string]any, raw string) {
	f.Helper()
	var last map[string]any
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if last = f.snapshot(ref); last["raw_state"] == raw {
			return
		}
	}
	f.Fatalf("job never became %s: %#v", raw, last)
}

// running lists the jobs the Schedulers hold and have not ended.
func (f *budgetFixture) running() []string {
	f.Helper()
	entries, err := os.ReadDir(f.state)
	if err != nil {
		f.Fatal(err)
	}
	var out []string
	for _, entry := range entries {
		if body, _ := os.ReadFile(filepath.Join(f.state, entry.Name())); string(body[:1]) == "R" {
			out = append(out, entry.Name())
		}
	}
	return out
}

func (f *budgetFixture) end(id string) {
	f.Helper()
	name := filepath.Join(f.state, id)
	body, err := os.ReadFile(name)
	if err != nil {
		f.Fatal(err)
	}
	if err := os.WriteFile(name, append([]byte("D"), body[1:]...), 0o600); err != nil {
		f.Fatal(err)
	}
}

func TestGPUJobsRunOneAfterAnotherAcrossClusters(t *testing.T) {
	f := newBudgetFixture(t, `{"gpu_budget":1}`)
	first := f.submit("one", gpuJob(1), "")
	second := f.submit("two", gpuJob(1), "second")
	third := f.submit("one", gpuJob(1), "")
	if queueID(stringField(first["native_id"])) != "" {
		t.Fatalf("a job with room must keep its native ID: %v", first)
	}
	if got := f.running(); len(got) != 1 {
		t.Fatalf("running = %v", got)
	}
	waiting := f.snapshot(second)
	if waiting["state"] != "queued" || waiting["raw_state"] != "MOLQ_WAITING" || waiting["terminal"] != false ||
		mapValue(waiting["native_diagnostic"])["gpu_budget"] != 1 {
		t.Fatalf("waiting = %#v", waiting)
	}
	// A job without GPUs does not wait for one.
	f.submit("one", gpuJob(0), "")
	if got := f.running(); len(got) != 2 {
		t.Fatalf("running = %v", got)
	}
	// Retrying a submission returns the job that waits, not a new one.
	if again := f.submit("two", gpuJob(1), "second"); again["native_id"] != second["native_id"] {
		t.Fatalf("replay = %v, want %v", again, second)
	}
	listed := f.call("jobs.list", map[string]any{"cluster": "two", "project_root": f.project})["snapshots"].([]map[string]any)
	if len(listed) != 1 || RefKey(mapValue(listed[0]["ref"])) != RefKey(second) {
		t.Fatalf("list = %#v", listed)
	}

	f.end(stringField(first["native_id"]))
	f.await(second, "JOB_STATE_RUNNING")
	if state := f.snapshot(third)["raw_state"]; state != "MOLQ_WAITING" {
		t.Fatalf("third = %v", state)
	}
	// The ID handed out while the job waited stays its ID everywhere.
	listed = f.call("jobs.list", map[string]any{"cluster": "two", "project_root": f.project})["snapshots"].([]map[string]any)
	if len(listed) != 1 || RefKey(mapValue(listed[0]["ref"])) != RefKey(second) || listed[0]["state"] != "running" {
		t.Fatalf("list after start = %#v", listed)
	}
	if outcome := f.call("jobs.cancel", map[string]any{"ref": second})["outcome"]; outcome != "accepted" {
		t.Fatalf("cancel = %v", outcome)
	}
	f.await(third, "JOB_STATE_RUNNING")
	f.await(second, "JOB_STATE_ENDED")
}

func TestFinishedJobIsNoticedWithoutAnybodyAsking(t *testing.T) {
	f := newBudgetFixture(t, `{"gpu_budget":1}`)
	f.submit("one", gpuJob(1), "")
	f.end(f.running()[0])
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		rows, err := f.service.Registry.OpenJobs(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) == 0 {
			return
		}
	}
	t.Fatal("nobody asked the Scheduler about the finished job")
}

func TestCancelledWaitingJobNeverStarts(t *testing.T) {
	f := newBudgetFixture(t, `{"gpu_budget":1}`)
	first := f.submit("one", gpuJob(1), "")
	second := f.submit("one", gpuJob(1), "")
	third := f.submit("one", gpuJob(1), "")
	f.call("jobs.cancel", map[string]any{"ref": second})
	if got := f.snapshot(second); got["state"] != "cancelled" || got["terminal"] != true {
		t.Fatalf("cancelled = %#v", got)
	}
	if outcome := f.call("jobs.cancel", map[string]any{"ref": second})["outcome"]; outcome != "already_terminal" {
		t.Fatalf("second cancel = %v", outcome)
	}
	f.end(stringField(first["native_id"]))
	f.await(third, "JOB_STATE_RUNNING")
	if got := f.running(); len(got) != 1 {
		t.Fatalf("running = %v", got)
	}
}

func TestJobOverTheBudgetIsRejected(t *testing.T) {
	f := newBudgetFixture(t, `{"gpu_budget":1,"cpu_budget":4}`)
	for _, method := range []string{"jobs.validate", "jobs.submit"} {
		params := map[string]any{"cluster": "one", "spec": gpuJob(2)}
		if method == "jobs.submit" {
			params["project_root"] = f.project
		}
		_, err := f.service.Call(method, params)
		failure, ok := err.(*protocol.Error)
		if !ok || failure.Kind != "INVALID_INPUT" || failure.Context["setting"] != "gpu_budget" {
			t.Fatalf("%s = %v", method, err)
		}
	}
}

func TestWaitingJobSurvivesARestartAndABudgetChange(t *testing.T) {
	f := newBudgetFixture(t, `{"gpu_budget":1}`)
	f.submit("one", gpuJob(1), "")
	second := f.submit("two", gpuJob(1), "")
	path := f.service.Registry.Path
	f.service.Close()
	service, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	f.service = service
	t.Cleanup(func() { service.Close() })
	f.attach()
	if state := f.snapshot(second)["raw_state"]; state != "MOLQ_WAITING" {
		t.Fatalf("after restart = %v", state)
	}
	f.set(`{"gpu_budget":null}`)
	f.await(second, "JOB_STATE_RUNNING")
}

func TestInterruptedStartIsFoundAgain(t *testing.T) {
	f := newBudgetFixture(t, `{"gpu_budget":1}`)
	cluster, _, err := f.service.cluster("one")
	if err != nil {
		t.Fatal(err)
	}
	// The Scheduler accepted the job, but its serve process died before writing that down.
	directory := f.project + "/.molq/jobs/" + "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	record := jobRecord{Spec: gpuJob(1)}
	record.Lookup.Directory, record.Lookup.Since = directory, time.Now().Add(-time.Hour)
	body, _ := json.Marshal(record)
	row := registry.Job{ID: "molq-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", ClusterID: stringField(cluster["id"]), Directory: directory, State: registry.Waiting, GPUs: 1}
	if err := os.WriteFile(filepath.Join(f.state, "job-lost"), []byte("R"+directory), 0o600); err != nil {
		t.Fatal(err)
	}
	_, item, err := f.service.cluster(row.ClusterID)
	if err != nil {
		t.Fatal(err)
	}
	row.Record = body
	if added, err := f.service.Registry.AddJob(t.Context(), row); err != nil || !added {
		t.Fatal(added, err)
	}
	if _, ok, err := f.service.Registry.TakeTurn(t.Context(), func([]registry.Job, []registry.Machine) registry.Turn { return registry.Turn{Start: row.ID} }); err != nil || !ok {
		t.Fatal(ok, err)
	}
	row.State = registry.Starting
	if _, ok := item.find(t.Context(), row, record); !ok {
		t.Fatal("the running job was not found")
	}
	waiting := f.submit("one", gpuJob(1), "")
	if state := f.snapshot(waiting)["raw_state"]; state != "MOLQ_WAITING" {
		t.Fatalf("the found job must keep its place: %v", state)
	}
	f.end("job-lost")
	f.await(waiting, "JOB_STATE_RUNNING")
}

func TestDemand(t *testing.T) {
	array := gpuJob(2)
	array["resources"].(map[string]any)["nodes"] = 2
	array["resources"].(map[string]any)["cpus_per_task"] = 4
	array["scheduling"] = map[string]any{"array": map[string]any{"indices": []any{0, 1, 2}, "max_concurrent": 2}}
	if got := demandOf(array); got != (demand{gpus: 8, cpus: 16}) {
		t.Fatalf("array demand = %+v", got)
	}
	if got := demandOf(gpuJob(0)); got != (demand{cpus: 1}) {
		t.Fatalf("default demand = %+v", got)
	}
}

func TestQueueOrder(t *testing.T) {
	row := func(id, state string, gpus, cpus int) registry.Job {
		return registry.Job{ID: id, State: state, GPUs: gpus, CPUs: cpus, Record: []byte("{}")}
	}
	after := func(item registry.Job, id string) registry.Job {
		item.Record = []byte(`{"spec":{"scheduling":{"dependencies":[{"ref":{"native_id":"` + id + `"}}]}}}`)
		return item
	}
	urgent := func(item registry.Job) registry.Job {
		item.Record = []byte(`{"spec":{"scheduling":{"priority":10}}}`)
		return item
	}
	budget := budgets{gpus: 1, cpus: 8}
	for name, item := range map[string]struct {
		rows []registry.Job
		want string
	}{
		"in order":                        {[]registry.Job{row("molq-a", "waiting", 1, 1), row("molq-b", "waiting", 1, 1)}, "molq-a"},
		"a higher priority goes first":    {[]registry.Job{row("molq-a", "waiting", 1, 1), urgent(row("molq-b", "waiting", 1, 1))}, "molq-b"},
		"CPU job passes a GPU wait":       {[]registry.Job{row("x", "active", 1, 1), row("molq-a", "waiting", 1, 1), row("molq-b", "waiting", 0, 2)}, "molq-b"},
		"no overtaking on the short one":  {[]registry.Job{row("x", "active", 0, 6), row("molq-a", "waiting", 0, 4), row("molq-b", "waiting", 0, 1)}, ""},
		"a dependency goes first":         {[]registry.Job{row("x", "active", 1, 1), row("molq-a", "waiting", 1, 1), after(row("molq-b", "waiting", 0, 1), "molq-a")}, ""},
		"an oversized one is not stuck":   {[]registry.Job{row("molq-a", "waiting", 2, 1), row("molq-b", "waiting", 1, 1)}, "molq-a"},
		"a starting job holds its places": {[]registry.Job{row("x", "starting", 1, 1), row("molq-a", "waiting", 1, 1)}, ""},
	} {
		if got := nextTurn(item.rows, nil, budget, time.Now(), nil); got.Start != item.want || got.Machine != nil {
			t.Errorf("%s: next = %q, want %q", name, got.Start, item.want)
		}
	}
}
