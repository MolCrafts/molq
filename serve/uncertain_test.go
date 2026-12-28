package serve

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MolCrafts/molq/lifecycle"
	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/registry"
	"github.com/MolCrafts/molq/scheduler"
)

// These tests are about what molq must not conclude when somebody does not answer.

type quietFixture struct {
	*testing.T
	service *Service
	root    string
}

// newQuietFixture has a service whose queue does nothing by itself.
func newQuietFixture(t *testing.T) *quietFixture {
	t.Helper()
	service, root := projectService(t)
	service.queue.stop()
	root, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	return &quietFixture{T: t, service: service, root: root}
}

func (f *quietFixture) machineCluster() string {
	f.Helper()
	return register(f.T, f.service, map[string]any{"name": "box", "scheduler": "shell", "capacity": map[string]any{"cpus": 2},
		"lifecycle": map[string]any{"command": []any{"false"}}})
}

// add stores a job in a state. digit makes its run ID.
func (f *quietFixture) add(cluster, digit, state string, alone bool, record jobRecord) (registry.Job, map[string]any) {
	f.Helper()
	run := strings.Repeat(digit, 32)
	row := registry.Job{ID: queuePrefix + run, ClusterID: cluster, Machine: cluster, State: state, Directory: filepath.Join(f.root, scheduler.ProjectJobs, run)}
	if alone {
		row.Machine, record.Machine = row.ID, &jobMachine{Image: "i", Capacity: map[string]any{"cpus": 1}}
	}
	record.Lookup.Directory = row.Directory
	if record.Lookup.Since.IsZero() {
		record.Lookup.Since = time.Now().UTC()
	}
	body, err := json.Marshal(record)
	if err != nil {
		f.Fatal(err)
	}
	row.Record = body
	if added, err := f.service.Registry.AddJob(f.Context(), row); err != nil || !added {
		f.Fatal(added, err)
	}
	return row, map[string]any{"registry_id": f.service.Registry.ID, "cluster_id": cluster, "native_id": row.ID, "incarnation": row.ID,
		"project_root": f.root, "run_id": run}
}

func (f *quietFixture) read(id string) (registry.Job, jobRecord) {
	f.Helper()
	row, err := f.service.Registry.Job(f.Context(), id)
	if err != nil {
		f.Fatal(err)
	}
	record, err := readJobRecord(row)
	if err != nil {
		f.Fatal(err)
	}
	return row, record
}

func (f *quietFixture) sql(statement string, args ...any) {
	f.Helper()
	db, err := sql.Open("sqlite", f.service.Registry.Path)
	if err != nil {
		f.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(statement, args...); err != nil {
		f.Fatal(err)
	}
}

func ran(id string) map[string]nativeIdentity {
	return map[string]nativeIdentity{id: {ID: strings.TrimPrefix(id, queuePrefix), Incarnation: "then"}}
}

// answering is a Scheduler with one answer to every search and query.
type answering struct {
	scheduler.Scheduler
	err     error
	jobs    map[string]scheduler.Job
	queries *int
}

func (answering) Receipts() bool                { return false }
func (answering) Validate(map[string]any) error { return nil }
func (a answering) RecoverSubmission(context.Context, scheduler.SubmissionLookup) (scheduler.Job, error) {
	return scheduler.Job{}, a.err
}
func (a answering) QueryMany(context.Context, []string, string) (map[string]scheduler.Job, error) {
	if a.queries != nil {
		*a.queries++
	}
	return a.jobs, a.err
}

func TestAnUnknownSubmissionFailsOnlyOnTheSchedulersWord(t *testing.T) {
	f := newQuietFixture(t)
	id := register(t, f.service, map[string]any{"name": "far", "scheduler": "slurm"})
	old := jobRecord{Adrift: true}
	old.Lookup.Since = time.Now().Add(-time.Hour)
	row, ref := f.add(id, "a", registry.Starting, false, old)
	f.sql("UPDATE jobs SET changed_at=?", time.Now().Add(-time.Hour).Unix())
	search := func(err error) string {
		attach(t, f.service, id, answering{err: err})
		f.service.releasePlaces(t.Context())
		now, _ := f.read(row.ID)
		return now.State
	}
	if state := search(protocol.Fail("TRANSPORT_UNAVAILABLE", "down", nil)); state != registry.Starting {
		t.Fatalf("an unreachable target made the job %s", state)
	}
	absent := protocol.FailOutcome("OUTCOME_UNKNOWN", "none", "unknown", map[string]any{"reason": "absent"})
	if state := search(absent); state != registry.Ended {
		t.Fatalf("a Scheduler without the job left it %s", state)
	}

	// The user may give up earlier, and is told what that means.
	row, ref = f.add(id, "b", registry.Starting, false, old)
	f.sql("UPDATE jobs SET changed_at=? WHERE id=?", time.Now().Add(-time.Hour).Unix(), row.ID)
	call(t, f.service, "jobs.cancel", map[string]any{"ref": ref})
	if now, record := f.read(row.ID); now.State != registry.Ended || record.Outcome != "cancelled" || record.Failure["kind"] != "OUTCOME_UNKNOWN" {
		t.Fatalf("given up = %s, %+v", now.State, record)
	}
	// A submission that is still being made is not given up.
	_, ref = f.add(id, "c", registry.Starting, false, jobRecord{})
	if _, err := f.service.Call("jobs.cancel", map[string]any{"ref": ref}); err == nil {
		t.Fatal("cancelled in the middle of a submission")
	}
}

func TestAJobFoundLateHasRun(t *testing.T) {
	record := jobRecord{Outcome: "failed", EndedAt: nowRFC3339(), Failure: map[string]any{"kind": "OUTCOME_UNKNOWN"}, Adrift: true}
	record.accept("molq-a", scheduler.Job{NativeID: "7", Incarnation: "x"}, true)
	if record.Outcome != "" || record.EndedAt != "" || record.Failure != nil || record.Adrift {
		t.Fatalf("record = %+v", record)
	}
}

func TestAFinishedJobWaitsForARegistryThatFails(t *testing.T) {
	f := newQuietFixture(t)
	id := register(t, f.service, map[string]any{"name": "local", "scheduler": "shell"})
	row, _ := f.add(id, "a", registry.Finished, false, jobRecord{Natives: ran("molq-a"), Final: map[string]scheduler.Job{"molq-a": {NativeID: "molq-a", State: "succeeded"}}})
	f.sql("UPDATE clusters SET definition='[]'") // Get fails, but the Cluster is still there.
	if f.service.collectJob(t.Context(), row) {
		t.Fatal("collected without a Cluster")
	}
	if now, _ := f.read(row.ID); now.State != registry.Finished {
		t.Fatalf("a failed read ended the job: %s", now.State)
	}
	f.sql("DELETE FROM clusters")
	f.service.collectJob(t.Context(), row)
	if now, record := f.read(row.ID); now.State != registry.Ended || record.lostOutput("molq-a")["kind"] != "CLUSTER_NOT_FOUND" {
		t.Fatalf("a removed Cluster: %s, %+v", now.State, record.Final)
	}
}

func TestALostMachineSaysWhyThereIsNoOutput(t *testing.T) {
	f := newQuietFixture(t)
	id := "molq-" + strings.Repeat("a", 32)
	end, directory := nowRFC3339(), filepath.Join(f.root, scheduler.ProjectJobs, strings.Repeat("a", 32))
	row, ref := f.add(f.machineCluster(), "a", registry.Finished, true, jobRecord{Natives: ran(id),
		Final: map[string]scheduler.Job{id: {NativeID: id, Incarnation: id, State: "succeeded", Source: "shell_receipt", EndedAt: &end, Workdir: &directory}}})
	f.service.collectJob(t.Context(), row)
	if now, _ := f.read(id); now.State != registry.Ended {
		t.Fatalf("state = %s", now.State)
	}
	_, err := f.service.Call("logs.read", map[string]any{"ref": ref})
	if err == nil || !strings.Contains(err.Error(), "could not be saved") {
		t.Fatalf("logs = %v", err)
	}
}

func TestOneSilentMachineHidesNoOtherJob(t *testing.T) {
	f := newQuietFixture(t)
	cluster := f.machineCluster()
	silent := "molq-" + strings.Repeat("a", 32)
	row, ref := f.add(cluster, "a", registry.Active, true, jobRecord{Natives: ran(silent)})
	waiting, other := f.add(cluster, "b", registry.Waiting, true, jobRecord{})
	for _, method := range []string{"jobs.list", "jobs.observe"} {
		result := call(t, f.service, method, map[string]any{"cluster": cluster, "project_root": f.root})
		listed := result["snapshots"].([]map[string]any)
		coverage := mapValue(result["coverage"])
		if len(listed) != 1 || mapValue(listed[0]["ref"])["native_id"] != waiting.ID || coverage["complete"] != false {
			t.Fatalf("%s = %#v", method, result)
		}
	}
	both := call(t, f.service, "jobs.get_many", map[string]any{"refs": []any{ref, other}, "consistency": "live"})
	if got := both["snapshots"].([]map[string]any); got[1]["state"] != "queued" {
		t.Fatalf("get_many = %#v", both)
	}

	// Its job can be given up, and the machine then has nothing to stay for.
	call(t, f.service, "jobs.cancel", map[string]any{"ref": ref})
	if now, record := f.read(row.ID); now.State != registry.Ended || record.Final[silent].State != "cancelled" || len(record.lostOutput(silent)) == 0 {
		t.Fatalf("cancelled = %s, %+v", now.State, record.Final)
	}
}

func TestForceClosesAMachineWithJobs(t *testing.T) {
	f := newQuietFixture(t)
	cluster := f.machineCluster()
	id := "molq-" + strings.Repeat("a", 32)
	f.add(cluster, "a", registry.Active, false, jobRecord{Natives: ran(id)})
	waiting, _ := f.add(cluster, "b", registry.Waiting, false, jobRecord{})
	machine, err := f.service.Registry.Machine(t.Context(), cluster)
	if err != nil {
		t.Fatal(err)
	}
	machine.State = lifecycle.Open
	if stored, err := f.service.Registry.StoreMachine(t.Context(), &machine); err != nil || !stored {
		t.Fatal(stored, err)
	}
	if _, err := f.service.closeCluster(t.Context(), "box", false); err == nil {
		t.Fatal("closed under a running job")
	}
	if _, err := f.service.closeCluster(t.Context(), "box", true); err != nil {
		t.Fatal(err)
	}
	if machine, _ = f.service.Registry.Machine(t.Context(), cluster); machine.State != closing {
		t.Fatalf("machine = %q", machine.State)
	}
	f.service.releasePlaces(t.Context())
	if now, record := f.read(id); now.State != registry.Ended || record.Final[id].FailureReason != "node_failure" {
		t.Fatalf("its job = %s, %+v", now.State, record.Final)
	}
	if now, _ := f.read(waiting.ID); now.State != registry.Waiting {
		t.Fatalf("the waiting job = %s", now.State)
	}
}

func TestHistorySaysHowFarItReaches(t *testing.T) {
	f := newQuietFixture(t)
	cluster := f.machineCluster()
	for days, complete := range map[int]bool{1: true, 14: false} {
		result := call(t, f.service, "jobs.history", map[string]any{"cluster": cluster, "since": time.Now().AddDate(0, 0, -days).UTC().Format(time.RFC3339)})
		if len(mapValue(result["coverage"])["errors"].([]map[string]any)) == 0 != complete || mapValue(result["query"])["source"] != "registry" {
			t.Fatalf("%d days: %#v", days, result)
		}
	}
}

func TestPruneKeepsWhatIsStillNeeded(t *testing.T) {
	f := newQuietFixture(t)
	id := register(t, f.service, map[string]any{"name": "far", "scheduler": "slurm"})
	ended := func(digit string) string {
		name := "molq-" + strings.Repeat(digit, 32)
		f.add(id, digit, registry.Ended, false, jobRecord{Natives: ran(name), Left: true, Lost: true})
		return name
	}
	running, over, gone, needed := ended("a"), ended("b"), ended("c"), ended("d")
	native := func(name, state string) scheduler.Job {
		return scheduler.Job{NativeID: strings.TrimPrefix(name, queuePrefix), Incarnation: "then", State: state}
	}
	attach(t, f.service, id, answering{jobs: map[string]scheduler.Job{
		strings.Repeat("a", 32): native(running, "running"), strings.Repeat("b", 32): native(over, "succeeded")}})
	f.add(id, "e", registry.Waiting, false, jobRecord{Spec: map[string]any{"scheduling": map[string]any{"dependencies": []any{
		map[string]any{"ref": map[string]any{"native_id": needed}, "condition": "after"}}}}})
	f.sql("UPDATE jobs SET changed_at=? WHERE state='ended'", time.Now().Add(-jobRetention-time.Hour).Unix())
	f.prune()
	for name, want := range map[string]string{running: registry.Active, over: registry.Finished, needed: registry.Ended} {
		if row, _ := f.read(name); row.State != want {
			t.Errorf("%s = %s, want %s", name[:6], row.State, want)
		}
	}
	if _, err := f.service.Registry.Job(t.Context(), gone); !os.IsNotExist(err) {
		t.Errorf("a job nobody knows stayed: %v", err)
	}
}

func TestASubmissionWithRoomAsksNoOtherCluster(t *testing.T) {
	f := newQuietFixture(t)
	call(t, f.service, "config.set", map[string]any{"key": "gpu_budget", "value": 2})
	other := register(t, f.service, map[string]any{"name": "far", "scheduler": "slurm"})
	queries := 0
	attach(t, f.service, other, answering{queries: &queries, err: protocol.Fail("TRANSPORT_UNAVAILABLE", "down", nil)})
	name := "molq-" + strings.Repeat("a", 32)
	f.add(other, "a", registry.Active, false, jobRecord{Natives: ran(name)})
	f.sql("UPDATE jobs SET gpus=1")
	_, item, err := f.service.cluster("far")
	if err != nil {
		t.Fatal(err)
	}
	for gpus, short := range map[int]bool{1: false, 2: true} {
		if got := f.service.short(t.Context(), item, gpuJob(gpus), nil); got != short {
			t.Errorf("%d GPUs: short = %v", gpus, got)
		}
	}
	near := register(t, f.service, map[string]any{"name": "near", "scheduler": "slurm"})
	attach(t, f.service, near, fileScheduler{state: t.TempDir(), cluster: "near"})
	call(t, f.service, "jobs.submit", map[string]any{"cluster": near, "project_root": f.root, "spec": gpuJob(1)})
	if queries != 0 {
		t.Fatalf("asked the other Cluster %d times", queries)
	}
}

func TestJobsWithTheirOwnMachineAreListedThroughALink(t *testing.T) {
	f := newQuietFixture(t)
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(f.root, link); err != nil {
		t.Fatal(err)
	}
	cluster := f.machineCluster()
	f.add(cluster, "a", registry.Waiting, true, jobRecord{})
	for _, project := range []string{f.root, link} {
		if listed := call(t, f.service, "jobs.list", map[string]any{"cluster": cluster, "project_root": project})["snapshots"].([]map[string]any); len(listed) != 1 {
			t.Fatalf("%s lists %d jobs", project, len(listed))
		}
	}
}
