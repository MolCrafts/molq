package serve

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/MolCrafts/molq/lifecycle"
	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/registry"
	"github.com/MolCrafts/molq/scheduler"
)

// These tests are about jobs that go on while something around them changes.

func (f *quietFixture) spec() map[string]any {
	f.Helper()
	spec, err := Normalize(gpuJob(0), nil)
	if err != nil {
		f.Fatal(err)
	}
	return spec
}

func (f *quietFixture) program(name, script string) string {
	f.Helper()
	file := filepath.Join(f.root, name)
	if err := os.WriteFile(file, []byte("#!/bin/sh\n"+script), 0o755); err != nil {
		f.Fatal(err)
	}
	return file
}

func (f *quietFixture) prune() {
	f.service.queue.pruned = time.Time{}
	f.service.queue.prune(f.Context())
	f.service.queue.calls.Wait()
}

func TestAJobOnAnotherHostIsNotDead(t *testing.T) {
	record := jobRecord{Natives: map[string]nativeIdentity{"a": {ID: "a", Incarnation: "i"}}}
	for raw, want := range map[string]bool{scheduler.OtherHost: true, "unknown": false} {
		jobs := map[string]scheduler.Job{"a": {NativeID: "a", Incarnation: "i", State: "unknown", RawState: raw}}
		if live, missing, _ := record.observe(jobs, true); live != want || missing == want {
			t.Errorf("%s: live %v, missing %v", raw, live, missing)
		}
	}
}

func TestAnExpiredLoginKeepsTheQueue(t *testing.T) {
	f := newQuietFixture(t)
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "ssh"), []byte("#!/bin/sh\necho 'me@hpc: Permission denied (publickey,keyboard-interactive).' >&2\nexit 255\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	id := register(t, f.service, map[string]any{"name": "hpc", "scheduler": "slurm", "transport": map[string]any{"kind": "ssh", "alias": "hpc"}})
	first, _ := f.add(id, "a", registry.Waiting, false, jobRecord{Spec: f.spec()})
	second, _ := f.add(id, "b", registry.Waiting, false, jobRecord{Spec: f.spec()})
	f.service.queue.advance(t.Context())
	for _, row := range []registry.Job{first, second} {
		if now, record := f.read(row.ID); now.State != registry.Waiting || record.Spec == nil {
			t.Fatalf("%s = %s, %v", row.ID, now.State, record.Failure)
		}
	}
	if _, record := f.read(first.ID); record.Failure["kind"] != "AUTH_REQUIRED" {
		t.Fatalf("the reason is not shown: %v", record.Failure)
	}
}

func TestSavingIsGivenUpOnlyAfterTrying(t *testing.T) {
	f := newQuietFixture(t)
	transport := f.program("transport", "exit 255\n")
	cluster := register(t, f.service, map[string]any{"name": "box", "scheduler": "shell", "capacity": map[string]any{"cpus": 2},
		"transport": map[string]any{"command": []any{transport}}, "lifecycle": map[string]any{"command": []any{"false"}}})
	id := "molq-" + strings.Repeat("a", 32)
	row, _ := f.add(cluster, "a", registry.Finished, true, jobRecord{Natives: ran(id), Final: map[string]scheduler.Job{id: {NativeID: id, State: "succeeded"}}})
	machine, err := f.service.Registry.Machine(t.Context(), row.ID)
	if err != nil {
		t.Fatal(err)
	}
	machine.State, machine.Since, machine.Address = lifecycle.Open, time.Now().Unix(), map[string]any{"host": "x"}
	if stored, err := f.service.Registry.StoreMachine(t.Context(), &machine); !stored || err != nil {
		t.Fatal(stored, err)
	}
	f.sql("UPDATE jobs SET changed_at=?", time.Now().Add(-2*time.Hour).Unix())
	stopped, cancel := context.WithCancel(t.Context())
	cancel()
	row, _ = f.read(row.ID)
	f.service.collectJob(stopped, row)
	if now, record := f.read(row.ID); now.State != registry.Finished || record.Saving.At != 0 {
		t.Fatalf("a stopping serve: %s, %+v", now.State, record.Saving)
	}
	f.service.collectJob(t.Context(), row)
	row, record := f.read(row.ID)
	if row.State != registry.Finished || record.Saving.At == 0 {
		t.Fatalf("after one attempt: %s, %+v", row.State, record.Saving)
	}
	record.Saving.Seconds = int64(furnishLimit/time.Second) + 1
	if _, err := f.service.moveJob(t.Context(), row, registry.Finished, record); err != nil {
		t.Fatal(err)
	}
	row, _ = f.read(row.ID)
	f.service.collectJob(t.Context(), row)
	if now, record := f.read(row.ID); now.State != registry.Ended || len(record.lostOutput(id)) == 0 {
		t.Fatalf("after an hour of attempts: %s, %+v", now.State, record.Final)
	}
}

type requeued struct {
	answering
	job *scheduler.Job
}

func (r requeued) Requeue(context.Context, scheduler.Job) error {
	r.job.Incarnation = "second"
	return nil
}

func (r requeued) QueryMany(context.Context, []string, string) (map[string]scheduler.Job, error) {
	return map[string]scheduler.Job{r.job.NativeID: *r.job}, nil
}

func TestARequeuedJobStaysTheSameJob(t *testing.T) {
	f := newQuietFixture(t)
	cluster := register(t, f.service, map[string]any{"name": "hpc", "scheduler": "slurm"})
	directory := filepath.Join(f.root, scheduler.ProjectJobs, strings.Repeat("a", 32))
	job := &scheduler.Job{NativeID: "7", Incarnation: "first", State: "running", RawState: "RUNNING", Source: "queue", Workdir: &directory}
	attach(t, f.service, cluster, requeued{job: job})
	row, ref := f.add(cluster, "a", registry.Active, false, jobRecord{Natives: map[string]nativeIdentity{"7": {ID: "7", Incarnation: "first"}}})
	ref["native_id"], ref["incarnation"] = "7", "first"
	call(t, f.service, "jobs.requeue", map[string]any{"ref": ref})
	f.service.releasePlaces(t.Context())
	if now, record := f.read(row.ID); now.State != registry.Active || record.Lost || record.Natives["7"].Incarnation != "second" {
		t.Fatalf("%s, lost %v, %v", now.State, record.Lost, record.Natives)
	}
	job.State = "succeeded"
	f.service.releasePlaces(t.Context())
	if now, record := f.read(row.ID); now.State != registry.Finished || record.Final["7"].State != "succeeded" {
		t.Fatalf("%s, %+v", now.State, record.Final)
	}
}

// A native ID that another job got later is not this job.
func TestAReusedNativeIDIsAnotherJob(t *testing.T) {
	other := "/p/" + scheduler.ProjectJobs + "/" + strings.Repeat("b", 32)
	record := jobRecord{Natives: map[string]nativeIdentity{"7": {ID: "7", Incarnation: "first"}},
		Lookup: scheduler.SubmissionLookup{Directory: "/p/" + scheduler.ProjectJobs + "/" + strings.Repeat("a", 32)}}
	live, missing, changed := record.observe(map[string]scheduler.Job{"7": {NativeID: "7", Incarnation: "x", State: "running", Workdir: &other}}, false)
	if live || !missing || changed {
		t.Fatal(live, missing, changed)
	}
}

func TestAnAnswerWithAnErrorStillCounts(t *testing.T) {
	f := newQuietFixture(t)
	cluster := register(t, f.service, map[string]any{"name": "hpc", "scheduler": "slurm"})
	add := func(digit string) registry.Job {
		row, _ := f.add(cluster, digit, registry.Active, false, jobRecord{Lost: true, Natives: map[string]nativeIdentity{digit: {ID: digit, Incarnation: "i"}}})
		return row
	}
	over, unknown := add("a"), add("b")
	attach(t, f.service, cluster, answering{err: protocol.Fail("SCHEDULER_UNAVAILABLE", "no accounting", nil),
		jobs: map[string]scheduler.Job{"a": {NativeID: "a", Incarnation: "i", State: "succeeded"}}})
	f.sql("UPDATE jobs SET changed_at=?", time.Now().Add(-time.Hour).Unix())
	f.service.releasePlaces(t.Context())
	if now, _ := f.read(over.ID); now.State != registry.Finished {
		t.Errorf("the job it knows = %s", now.State)
	}
	if now, _ := f.read(unknown.ID); now.State != registry.Active {
		t.Errorf("the job nobody could ask about = %s", now.State)
	}
}

func TestADeadClusterHoldsNobodyBack(t *testing.T) {
	f := newQuietFixture(t)
	call(t, f.service, "config.set", map[string]any{"key": "gpu_budget", "value": 8})
	dead := register(t, f.service, map[string]any{"name": "a", "scheduler": "slurm", "transport": map[string]any{"command": []any{f.program("down", "exit 255\n")}}})
	fine := register(t, f.service, map[string]any{"name": "b", "scheduler": "slurm"})
	attach(t, f.service, fine, fileScheduler{state: t.TempDir(), cluster: "b"})
	first, _ := f.add(dead, "a", registry.Waiting, false, jobRecord{Spec: f.spec()})
	second, _ := f.add(fine, "b", registry.Waiting, false, jobRecord{Spec: f.spec()})
	f.sql("UPDATE jobs SET gpus=1")
	f.service.queue.advance(t.Context())
	if now, _ := f.read(first.ID); now.State != registry.Waiting {
		t.Errorf("the job of the dead Cluster = %s", now.State)
	}
	if now, _ := f.read(second.ID); now.State != registry.Active {
		t.Errorf("the other job = %s", now.State)
	}
}

func TestPruneAsksADeadHostOnce(t *testing.T) {
	f := newQuietFixture(t)
	calls := filepath.Join(f.root, "calls")
	cluster := register(t, f.service, map[string]any{"name": "far", "scheduler": "slurm",
		"transport": map[string]any{"command": []any{f.program("down", "echo x >> '"+calls+"'\nexit 255\n")}}})
	for _, digit := range []string{"a", "b", "c"} {
		f.add(cluster, digit, registry.Ended, false, jobRecord{Natives: ran("molq-" + strings.Repeat(digit, 32)), Left: true})
	}
	f.sql("UPDATE jobs SET changed_at=?", time.Now().Add(-jobRetention-time.Hour).Unix())
	f.sql("UPDATE jobs SET changed_at=? WHERE id LIKE 'molq-c%'", time.Now().Add(-2*jobRetention-time.Hour).Unix())
	f.prune()
	if asked, _ := os.ReadFile(calls); len(asked) != 2 {
		t.Errorf("asked %d times", len(asked)/2)
	}
	for digit, want := range map[string]bool{"a": true, "b": true, "c": false} {
		if _, err := f.service.Registry.Job(t.Context(), "molq-"+strings.Repeat(digit, 32)); (err == nil) != want {
			t.Errorf("record %s: %v", digit, err)
		}
	}
}

func TestAChangeByAnotherProcessTakesEffect(t *testing.T) {
	f := newQuietFixture(t)
	register(t, f.service, map[string]any{"name": "hpc", "scheduler": "slurm", "launcher": "srun"})
	if _, _, err := f.service.cluster("hpc"); err != nil {
		t.Fatal(err)
	}
	other, err := Open(f.service.Registry.Path)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	call(t, other, "clusters.update", map[string]any{"cluster": "hpc", "expected_revision": 1, "definition": map[string]any{"name": "hpc", "scheduler": "slurm", "launcher": "mpirun"}})
	_, item, err := f.service.cluster("hpc")
	if err != nil || item.definition["launcher"] != "mpirun" {
		t.Fatal(item.definition, err)
	}
	if _, again, _ := f.service.cluster("hpc"); again != item {
		t.Fatal("made a new Scheduler without a change")
	}
}

func TestTheMachineOfAJobIsShownAndCloses(t *testing.T) {
	f := newQuietFixture(t)
	cluster := f.machineCluster()
	stuck, _ := f.add(cluster, "a", registry.Ended, true, jobRecord{})
	open, _ := f.add(cluster, "b", registry.Active, true, jobRecord{Natives: ran("molq-" + strings.Repeat("b", 32))})
	f.sql("INSERT INTO machines VALUES (?, ?, ?)", stuck.ID, cluster, `{"state":"closing","since":1,"failure":{"kind":"AUTH_REQUIRED","message":"key expired"}}`)
	f.sql("INSERT INTO machines VALUES (?, ?, ?)", open.ID, cluster, `{"state":"open","since":1}`)
	shown := func(value any) map[string]map[string]any {
		out := map[string]map[string]any{}
		for _, raw := range anySlice(mapValue(mapValue(value)["machine"])["jobs"]) {
			out[stringField(mapValue(raw)["job"])] = mapValue(raw)
		}
		return out
	}
	jobs := shown(call(t, f.service, "clusters.get", map[string]any{"cluster": "box"}))
	if len(jobs) != 2 || mapValue(jobs[stuck.ID]["error"])["kind"] != "AUTH_REQUIRED" || jobs[open.ID]["state"] != "open" {
		t.Fatalf("machines of jobs = %v", jobs)
	}
	if got := shown(call(t, f.service, "clusters.close", map[string]any{"cluster": "box"}))[open.ID]["state"]; got != "open" {
		t.Fatalf("closed under a running job: %v", got)
	}
	if got := shown(call(t, f.service, "clusters.close", map[string]any{"cluster": "box", "force": true}))[open.ID]["state"]; got != closing {
		t.Fatalf("force: %v", got)
	}
}

func TestALostMachineSaysWhy(t *testing.T) {
	f := newQuietFixture(t)
	life := f.program("life", `echo '{"result":{"state":"closed","reason":"evicted"}}'`+"\n")
	cluster := register(t, f.service, map[string]any{"name": "box", "scheduler": "shell", "capacity": map[string]any{"cpus": 2}, "lifecycle": map[string]any{"command": []any{life}}})
	id := "molq-" + strings.Repeat("a", 32)
	f.add(cluster, "a", registry.Active, false, jobRecord{Natives: ran(id)})
	f.sql("INSERT INTO machines VALUES (?, ?, ?)", cluster, cluster, `{"state":"open","since":1,"address":{"host":"h"}}`)
	machine, err := f.service.Registry.Machine(t.Context(), cluster)
	if err != nil {
		t.Fatal(err)
	}
	f.service.turnMachine(t.Context(), &machine)
	if stored, err := f.service.Registry.StoreMachine(t.Context(), &machine); !stored || err != nil || machine.State != closing {
		t.Fatal(stored, err, machine.State, machine.Failure)
	}
	f.service.releasePlaces(t.Context())
	_, record := f.read(id)
	if mapValue(record.lostOutput(id)["context"])["reason"] != "evicted" {
		t.Fatalf("end = %+v", record.Final)
	}
}

func TestAMissingRunDirectoryIsSaid(t *testing.T) {
	f := newQuietFixture(t)
	cluster := register(t, f.service, map[string]any{"name": "here", "scheduler": "shell"})
	id := "molq-" + strings.Repeat("a", 32)
	final := map[string]scheduler.Job{id: {NativeID: id, State: "succeeded"}}
	row, _ := f.add(cluster, "a", registry.Finished, false, jobRecord{Natives: ran(id), Final: final})
	f.service.collectJob(t.Context(), row)
	if now, record := f.read(id); now.State != registry.Ended || !record.Left || len(record.lostOutput(id)) == 0 {
		t.Fatalf("%s, %+v", now.State, record)
	}
	// After a crash between removing the files and writing the end down.
	second := "molq-" + strings.Repeat("b", 32)
	row, _ = f.add(cluster, "b", registry.Finished, false, jobRecord{Natives: ran(second), Final: map[string]scheduler.Job{second: {NativeID: second, State: "succeeded"}}})
	if err := f.service.Registry.StoreOutput(t.Context(), second, map[string][]byte{"stdout": []byte("x")}); err != nil {
		t.Fatal(err)
	}
	f.service.collectJob(t.Context(), row)
	if now, record := f.read(second); now.State != registry.Ended || record.Left || len(record.lostOutput(second)) != 0 {
		t.Fatalf("%s, %+v", now.State, record)
	}
}

// Records of the version before are read by field name.
func TestStoredRecordsKeepTheirFieldNames(t *testing.T) {
	stored := `{"NativeID":"7","Members":null,"FailureReason":"timeout","NativeDiagnostic":{"a":1},"Incarnation":"i","State":"timed_out","Source":"accounting","RawState":"TIMEOUT",` +
		`"ExitCode":3,"Workdir":"/w","ProjectRoot":"/p","RunID":"r","Name":"n","StdoutPath":"/o","StderrPath":"/e","Comment":"c","SubmittedAt":"1","StartedAt":"2","EndedAt":"3",` +
		`"EstimatedStartAt":"4","Partition":"q","Account":"a","QOS":"s"}`
	var job scheduler.Job
	if err := json.Unmarshal([]byte(stored), &job); err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	var got, want map[string]any
	if json.Unmarshal(body, &got) != nil || json.Unmarshal([]byte(stored), &want) != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("a stored end reads as %s", body)
	}
	lookup := `{"Directory":"/d","NativeID":"7","Name":"n","Since":"2026-01-02T03:04:05Z","Indices":[1,2]}`
	var search scheduler.SubmissionLookup
	if err := json.Unmarshal([]byte(lookup), &search); err != nil {
		t.Fatal(err)
	}
	if body, err = json.Marshal(search); err != nil || string(body) != lookup {
		t.Fatalf("a stored search reads as %s, %v", body, err)
	}
}

// The config of a program is not molq's, so it arrives as it was written.
func TestAProgramGetsItsNumbersUnchanged(t *testing.T) {
	f := newQuietFixture(t)
	said := filepath.Join(f.root, "said")
	program := f.program("life", "cat > '"+said+"'\n"+`echo '{"result":{"state":"closed"}}'`+"\n")
	var definition any
	if err := protocol.Unmarshal([]byte(`{"name":"box","scheduler":"shell","capacity":{"cpus":2},"lifecycle":{"command":["`+program+`"],"config":{"account":9007199254740993}}}`), &definition); err != nil {
		t.Fatal(err)
	}
	cluster := register(t, f.service, mapValue(definition))
	machine, err := f.service.Registry.Machine(t.Context(), cluster)
	if err != nil {
		t.Fatal(err)
	}
	machine.State = closing
	f.service.turnMachine(t.Context(), &machine)
	if got, _ := os.ReadFile(said); !strings.Contains(string(got), "9007199254740993") {
		t.Fatalf("the program was told %s", got)
	}
}

// One job that cannot be read leaves the others visible, and is reported.
func TestAnUnreadableJobHidesNoOther(t *testing.T) {
	f := newQuietFixture(t)
	bin := t.TempDir()
	queue := `{"jobs":[{"job_id":7,"job_state":["RUNNING"],"submit_time":1710000000},{"job_id":8,"job_state":["RUNNING"]},{"job_id":"x"}]}`
	history := `{"jobs":[{"job_id":5,"state":{"current":["COMPLETED"]},"time":{"submission":1710000000,"end":1710000010}},{"job_id":"x"}]}`
	for name, script := range map[string]string{
		"squeue": "case \"$*\" in *--json*) cat <<'E'\n" + queue + "\nE\n;; *) printf '7\\n8\\n';; esac\n",
		"sacct":  "cat <<'E'\n" + history + "\nE\n",
	} {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+script), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	register(t, f.service, map[string]any{"name": "hpc", "scheduler": "slurm", "transport": map[string]any{"kind": "local"}})
	for method, want := range map[string]string{"jobs.list": "7", "jobs.history": "5"} {
		params := map[string]any{"cluster": "hpc"}
		if method == "jobs.history" {
			params["since"], params["until"] = "2024-03-09T00:00:00Z", "2024-03-10T00:00:00Z"
		}
		answer, err := f.service.query(t.Context(), method, params)
		if err != nil {
			t.Fatalf("%s: %v", method, err)
		}
		result := answer.(map[string]any)
		snapshots := result["snapshots"].([]map[string]any)
		if len(snapshots) != 1 || mapValue(snapshots[0]["ref"])["native_id"] != want || mapValue(result["coverage"])["complete"] != false {
			t.Fatalf("%s = %v", method, result)
		}
	}
}
