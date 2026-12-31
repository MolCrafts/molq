package serve

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/registry"
)

// lifecycleScript is a site's lifecycle whose machines are files: $0.d/m.<id>. The
// fake ssh of machineFixture then runs on this host what is meant for it.
const lifecycleScript = `#!/bin/sh
d=$0.d
request=$(cat)
echo "$request" > "$d/request.$1"
echo "$1" >> "$d/calls"
box=$d/m.$(sed 's/.*"id":"\([^"]*\)".*/\1/' <<EOF
$request
EOF
)
if [ -f "$d/answer.$1" ]; then cat "$d/answer.$1"; exit 0; fi
case $1 in
open)
  [ -f "$box" ] || { echo made >> "$d/made"; : > "$box"; }
  echo '{"result":{}}' ;;
status)
  if [ ! -f "$box" ]; then echo '{"result":{"state":"closed"}}'
  else echo '{"result":{"state":"open","connection":{"host":"10.0.0.1","port":2222,"user":"root"}}}'; fi ;;
close) rm -f "$box"; echo '{"result":{}}' ;;
esac
`

type machineFixture struct {
	*budgetFixture
	project string
	root    string
}

// Set once: the services of all tests read it.
func init() { machineCheck = 50 * time.Millisecond }

func newMachineFixture(t *testing.T, settings string, names ...string) *machineFixture {
	t.Helper()
	f := &machineFixture{budgetFixture: newBudgetFixture(t, settings)}
	t.Cleanup(func() { f.service.Close() }) // before the fixture's own
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	f.root, f.project = root, filepath.Join(root, "project")
	bin := filepath.Join(root, "bin")
	for _, directory := range []string{f.project, bin} {
		if err := os.Mkdir(directory, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	state := fmt.Sprintf("/tmp/%04x-", rand.IntN(1<<16))
	t.Cleanup(func() {
		tickets, _ := filepath.Glob(state + "*/r.*")
		for _, name := range tickets {
			if body, err := os.ReadFile(name); err == nil {
				if pid, err := strconv.Atoi(strings.Fields(string(body))[0]); err == nil {
					_ = syscall.Kill(-pid, syscall.SIGKILL)
				}
			}
		}
		_ = os.RemoveAll(state + strconv.Itoa(os.Getuid()))
	})
	f.write("bin/ssh", "#!/bin/sh\necho \"$*\" >> "+root+"/ssh.log\n[ ! -f "+root+"/unreachable ] || { echo 'Connection refused' >&2; exit 255; }\n"+
		// Jobs of other tests must not share this machine's tickets. The path keeps its length.
		"for last; do :; done\nLC_ALL=C sed 's#/tmp/molq-#"+state+"#g' | sh -c \"$(printf '%s' \"$last\" | sed 's#/tmp/molq-#"+state+"#g')\"\n")
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	for _, name := range names {
		f.register(name, 1, 3600)
	}
	return f
}

func (f *machineFixture) write(name, text string) {
	f.Helper()
	if err := os.WriteFile(filepath.Join(f.root, name), []byte(text), 0o755); err != nil {
		f.Fatal(err)
	}
}

func (f *machineFixture) read(name string) string {
	body, _ := os.ReadFile(filepath.Join(f.root, name))
	return strings.TrimSpace(string(body))
}

func (f *machineFixture) register(name string, gpus, idle int) {
	f.Helper()
	f.write(name, lifecycleScript)
	if err := os.MkdirAll(filepath.Join(f.root, name+".d"), 0o755); err != nil {
		f.Fatal(err)
	}
	// The CPUs are more than this host has, so its other jobs do not matter.
	f.call("clusters.register", map[string]any{"name": name, "scheduler": "shell",
		"capacity":  map[string]any{"cpus": 1000000, "gpus": gpus, "bind": false},
		"lifecycle": map[string]any{"command": []any{filepath.Join(f.root, name)}, "config": map[string]any{"image": "x"}, "idle_seconds": idle}})
}

func (f *machineFixture) job(cluster, command string) map[string]any {
	f.Helper()
	spec := gpuJob(1)
	delete(spec["execution"].(map[string]any), "container")
	spec["execution"].(map[string]any)["units"] = []any{map[string]any{"id": "main", "command": map[string]any{"kind": "shell", "command": command}}}
	return mapValue(f.call("jobs.submit", map[string]any{"cluster": cluster, "spec": spec, "project_root": f.project})["ref"])
}

func (f *machineFixture) until(what string, check func() bool) {
	f.Helper()
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if check() {
			return
		}
	}
	f.Fatalf("never: %s", what)
}

func (f *machineFixture) state(cluster string) string {
	f.Helper()
	return stringField(mapValue(f.call("clusters.get", map[string]any{"cluster": cluster})["machine"])["state"])
}

func (f *machineFixture) awaitJob(ref map[string]any, state string) map[string]any {
	f.Helper()
	var last map[string]any
	f.until(fmt.Sprintf("job %v %s", ref["native_id"], state), func() bool {
		result, err := f.service.Call("jobs.get", map[string]any{"ref": ref, "consistency": "live"})
		if err != nil {
			return false // The machine is out of reach for now.
		}
		last = mapValue(result)["snapshots"].([]map[string]any)[0]
		return last["state"] == state
	})
	return last
}

func (f *machineFixture) refuses(kind, method string, params map[string]any) {
	f.Helper()
	_, err := f.service.Call(method, params)
	if failure, ok := err.(*protocol.Error); !ok || failure.Kind != kind {
		f.Fatalf("%s = %v, want %s", method, err, kind)
	}
}

func TestOneMachineRunsManyJobsAndClosesWhenIdle(t *testing.T) {
	f := newMachineFixture(t, `{"gpu_budget":1}`, "box")
	first := f.job("box", "echo first; echo $CUDA_VISIBLE_DEVICES; until [ -e gate ]; do sleep 0.05; done")
	if queueID(stringField(first["native_id"])) == "" {
		t.Fatalf("a job of a machine needs an ID that outlives it: %v", first)
	}
	f.awaitJob(first, "running")
	second := f.job("box", "echo second")
	f.until("second on the machine", func() bool { return f.snapshot(second)["raw_state"] == "queued" })
	if state := f.state("box"); state != "open" {
		t.Fatalf("machine = %s", state)
	}
	if got := f.call("jobs.list", map[string]any{"cluster": "box", "project_root": f.project})["snapshots"].([]map[string]any); len(got) != 2 {
		t.Fatalf("listed %d jobs", len(got))
	}
	f.refuses("CONFLICT", "clusters.close", map[string]any{"cluster": "box"})
	f.refuses("CONFLICT", "clusters.remove", map[string]any{"cluster": "box", "expected_revision": 1})
	workdir := filepath.Join(f.project, ".molq/jobs", stringField(first["run_id"]))
	if err := os.WriteFile(filepath.Join(workdir, "gate"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	f.awaitJob(first, "succeeded")
	f.awaitJob(second, "succeeded")
	log := f.call("logs.read", map[string]any{"ref": first, "stream": "stdout"})["text"]
	if log != "first\n0\n" {
		t.Fatalf("log = %q", log)
	}
	if !strings.Contains(f.read("ssh.log"), "-p 2222 -l root") {
		t.Fatalf("ssh = %s", f.read("ssh.log"))
	}
	f.until("both jobs left the queue", func() bool {
		rows, _ := f.service.Registry.OpenJobs(t.Context())
		return len(rows) == 0
	})
	f.until("closed on request", func() bool {
		_, err := f.service.Call("clusters.close", map[string]any{"cluster": "box"})
		return err == nil && f.state("box") == "closed"
	})
	if made := f.read("box.d/made"); made != "made" {
		t.Fatalf("machines made: %q", made)
	}
	// The cluster and its jobs outlive the machine; its files do not come from here.
	if done := f.awaitJob(first, "succeeded"); done["terminal"] != true || done["exit_code"] == nil || done["started_at"] == nil {
		t.Fatalf("final state = %#v", done)
	}
	if outcome := f.call("jobs.cancel", map[string]any{"ref": first})["outcome"]; outcome != "already_terminal" {
		t.Fatalf("cancel = %v", outcome)
	}
	victim := filepath.Join(f.project, "victim")
	if err := os.WriteFile(victim, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	f.refuses("TRANSPORT_UNAVAILABLE", "files.remove", map[string]any{"cluster": "box", "path": victim})
	if log := f.call("logs.read", map[string]any{"ref": first, "offset": 6})["text"]; log != "0\n" {
		t.Fatalf("log without the machine = %q", log)
	}
	if left, _ := filepath.Glob(filepath.Join(f.project, ".molq/jobs/*/*")); len(left) != 1 || left[0] != filepath.Join(workdir, "gate") {
		t.Fatalf("files left: %v", left)
	}
	f.refuses("TRANSPORT_UNAVAILABLE", "files.transfer", map[string]any{"sources": []any{map[string]any{"path": victim}},
		"destination": map[string]any{"cluster": "box", "path": f.project + "/copy"}})
	if _, err := os.Stat(victim); err != nil {
		t.Fatal("a closed machine meant this host")
	}
	// The next job opens it again.
	f.awaitJob(f.job("box", "true"), "succeeded")
	if made := f.read("box.d/made"); made != "made\nmade" {
		t.Fatalf("machines made: %q", made)
	}
}

func TestIdleTimeAndTheBudgetCloseAMachine(t *testing.T) {
	f := newMachineFixture(t, `{"gpu_budget":1}`, "left", "right")
	f.register("three", 1, 0)
	f.awaitJob(f.job("left", "true"), "succeeded")
	// The other machine needs the only GPU: the idle one makes room at once.
	f.awaitJob(f.job("right", "true"), "succeeded")
	if f.state("left") != "closed" || f.state("right") != "open" {
		t.Fatalf("left = %s, right = %s", f.state("left"), f.state("right"))
	}
	f.awaitJob(f.job("three", "true"), "succeeded")
	f.until("closed after its idle time", func() bool { return f.state("three") == "closed" })
	f.register("large", 2, 0)
	params := map[string]any{"cluster": "large", "spec": map[string]any{"execution": map[string]any{"units": []any{map[string]any{"id": "main", "command": map[string]any{"kind": "argv", "argv": []any{"true"}}}}}}}
	f.refuses("INVALID_INPUT", "jobs.validate", params)
}

func TestAMachineThatCannotOpenEndsItsJobs(t *testing.T) {
	f := newMachineFixture(t, `{}`, "box")
	f.write("box.d/answer.open", `{"error":{"kind":"SCHEDULER_UNAVAILABLE","message":"try later","outcome":"unknown","context":{}}}`)
	job := f.job("box", "true")
	f.until("the reason is shown", func() bool {
		return stringField(mapValue(mapValue(f.snapshot(job)["native_diagnostic"])["error"])["message"]) == "try later"
	})
	f.write("box.d/answer.open", `not json`)
	time.Sleep(100 * time.Millisecond)
	if state := f.snapshot(job)["state"]; state != "queued" {
		t.Fatalf("a passing error ended the job: %v", state)
	}
	f.write("box.d/answer.open", `{"error":{"kind":"INVALID_INPUT","message":"no such image","outcome":"not_applied","context":{}}}`)
	failed := f.awaitJob(job, "failed")
	if stringField(mapValue(mapValue(failed["native_diagnostic"])["error"])["message"]) != "no such image" {
		t.Fatalf("failed = %#v", failed)
	}
	f.until("cleaned up", func() bool { return f.state("box") == "closed" })
	if !strings.Contains(f.read("box.d/calls"), "close") {
		t.Fatal("a failed opening must be closed")
	}
}

func TestALostMachineEndsItsJobs(t *testing.T) {
	f := newMachineFixture(t, `{}`, "box")
	job := f.job("box", "sleep 60")
	f.awaitJob(job, "running")
	// Not reachable is not the same as gone.
	f.write("unreachable", "")
	f.write("box.d/answer.status", `{"error":{"kind":"SCHEDULER_UNAVAILABLE","message":"down","outcome":"unknown","context":{}}}`)
	time.Sleep(200 * time.Millisecond)
	if rows, _ := f.service.Registry.OpenJobs(t.Context()); len(rows) != 1 {
		t.Fatal("an error ended the job")
	}
	f.write("box.d/answer.status", `{"result":{"state":"closed","reason":"evicted"}}`)
	lost := f.awaitJob(job, "failed")
	if lost["failure_reason"] != "node_failure" {
		t.Fatalf("lost = %#v", lost)
	}
	f.until("closed", func() bool { return f.state("box") == "closed" })
}

func TestForceClosesAMachineThatNoLongerAnswers(t *testing.T) {
	f := newMachineFixture(t, `{}`, "box")
	job := f.job("box", "sleep 60")
	f.awaitJob(job, "running")
	f.write("unreachable", "") // The lifecycle still calls it open.
	f.refuses("CONFLICT", "clusters.close", map[string]any{"cluster": "box"})
	f.until("closing", func() bool {
		_, err := f.service.Call("clusters.close", map[string]any{"cluster": "box", "force": true})
		return err == nil
	})
	if lost := f.awaitJob(job, "failed"); lost["failure_reason"] != "node_failure" {
		t.Fatalf("lost = %#v", lost)
	}
	f.until("closed", func() bool { return f.state("box") == "closed" })
}

func TestCancelledJobClosesTheMachineThatOpensForIt(t *testing.T) {
	f := newMachineFixture(t, `{}`, "box")
	f.write("box.d/answer.status", `{"result":{"state":"opening"}}`)
	job := f.job("box", "true")
	f.until("asked for", func() bool { return f.read("box.d/made") != "" })
	if outcome := f.call("jobs.cancel", map[string]any{"ref": job})["outcome"]; outcome != "accepted" {
		t.Fatalf("cancel = %v", outcome)
	}
	f.until("closing", func() bool { return f.state("box") == "closing" })
	next := f.job("box", "true") // It must not land on the machine that goes away.
	if err := os.Remove(filepath.Join(f.root, "box.d/answer.status")); err != nil {
		t.Fatal(err)
	}
	f.awaitJob(next, "succeeded")
	if made := f.read("box.d/made"); made != "made\nmade" {
		t.Fatalf("machines made: %q", made)
	}
}

func TestMachineSurvivesARestartAndTwoServeProcesses(t *testing.T) {
	f := newMachineFixture(t, `{"gpu_budget":1}`, "box")
	job := f.job("box", "until [ -e "+f.root+"/gate ]; do sleep 0.05; done")
	f.awaitJob(job, "running")
	path := f.service.Registry.Path
	f.service.Close()
	var others []*Service
	for range 2 {
		service, err := Open(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { service.Close() })
		others = append(others, service)
	}
	f.service = others[0]
	f.awaitJob(job, "running")
	f.write("gate", "")
	f.awaitJob(job, "succeeded")
	for index := range 4 {
		f.service = others[index%2]
		f.awaitJob(f.job("box", "true"), "succeeded")
	}
	if made := f.read("box.d/made"); made != "made" {
		t.Fatalf("machines made: %q", made)
	}
}

func TestLinkedProjectIsRefusedOnTheMachine(t *testing.T) {
	f := newMachineFixture(t, `{}`, "box")
	link := filepath.Join(f.root, "link")
	if err := os.Symlink(f.project, link); err != nil {
		t.Fatal(err)
	}
	f.project = link
	failed := f.awaitJob(f.job("box", "true"), "failed")
	if mapValue(mapValue(failed["native_diagnostic"])["error"])["kind"] != "INVALID_INPUT" {
		t.Fatalf("failed = %#v", failed)
	}
}

func TestTurnsOfMachines(t *testing.T) {
	now := time.Now()
	box := func(id, state string) registry.Machine {
		return registry.Machine{ID: id, ClusterID: id, State: state, Since: now.Unix(), Definition: map[string]any{
			"capacity": map[string]any{"cpus": 4, "gpus": 1}, "lifecycle": map[string]any{"idle_seconds": 60}}}
	}
	row := func(id, cluster, state string) registry.Job {
		return registry.Job{ID: id, ClusterID: cluster, Machine: cluster, State: state, Record: []byte("{}")}
	}
	for name, item := range map[string]struct {
		rows     []registry.Job
		machines []registry.Machine
		budget   int
		want     string
	}{
		"a job opens its machine":             {[]registry.Job{row("1", "a", "waiting")}, []registry.Machine{box("a", "")}, 1, "a opening"},
		"a job waits for the opening":         {[]registry.Job{row("1", "a", "waiting")}, []registry.Machine{box("a", "opening")}, 1, ""},
		"a job starts on the open machine":    {[]registry.Job{row("1", "a", "active"), row("2", "a", "waiting")}, []registry.Machine{box("a", "open")}, 1, "2"},
		"never on a closing one":              {[]registry.Job{row("1", "a", "waiting")}, []registry.Machine{box("a", "closing")}, 0, ""},
		"a busy machine keeps its place":      {[]registry.Job{row("1", "a", "active"), row("2", "b", "waiting")}, []registry.Machine{box("a", "open"), box("b", "")}, 1, ""},
		"an idle one makes room":              {[]registry.Job{row("2", "b", "waiting")}, []registry.Machine{box("a", "open"), box("b", "")}, 1, "a closing"},
		"no overtaking onto the open machine": {[]registry.Job{row("1", "b", "waiting"), row("2", "a", "waiting")}, []registry.Machine{box("a", "open"), box("b", "")}, 1, "a closing"},
		"two fit a larger budget":             {[]registry.Job{row("1", "a", "active"), row("2", "b", "waiting")}, []registry.Machine{box("a", "open"), box("b", "")}, 2, "b opening"},
		"an unused opening is given up":       {nil, []registry.Machine{box("a", "opening")}, 1, "a closing"},
		"an idle machine stays a while":       {nil, []registry.Machine{box("a", "open")}, 1, ""},
	} {
		turn := nextTurn(item.rows, item.machines, budgets{gpus: item.budget}, now, nil)
		got := turn.Start
		if turn.Machine != nil {
			got = turn.Machine.ClusterID + " " + turn.Machine.State
		}
		if got != item.want {
			t.Errorf("%s: %q, want %q", name, got, item.want)
		}
	}
}

func TestAMachineIsUsedOnlyWhenJobsCanRunThere(t *testing.T) {
	f := newMachineFixture(t, `{}`, "box")
	// It runs, and its SSH server is still starting.
	f.write("unreachable", "")
	job := f.job("box", "true")
	f.until("the refusal is shown", func() bool {
		return stringField(mapValue(mapValue(f.snapshot(job)["native_diagnostic"])["error"])["kind"]) == "TRANSPORT_UNAVAILABLE"
	})
	if state := f.state("box"); state != "opening" {
		t.Fatalf("machine = %s", state)
	}
	if err := os.Remove(filepath.Join(f.root, "unreachable")); err != nil {
		t.Fatal(err)
	}
	f.awaitJob(job, "succeeded")

	// An image without the programs a job needs is reported, not waited for.
	other := newMachineFixture(t, `{}`, "bare")
	other.write("bin/ssh", "#!/bin/sh\necho 'ps lscpu '\n")
	failed := other.awaitJob(other.job("bare", "true"), "failed")
	reason := mapValue(mapValue(failed["native_diagnostic"])["error"])
	if missing := fmt.Sprint(mapValue(reason["context"])["missing"]); missing != "[ps lscpu]" {
		t.Fatalf("reason = %#v", reason)
	}
	other.until("cleaned up", func() bool { return other.state("bare") == "closed" })
}

func TestAPanicEndsOneCall(t *testing.T) {
	f := newMachineFixture(t, `{}`, "box")
	f.refuses("INVALID_INPUT", "connections.authenticate", map[string]any{"cluster": "box", "code": "123456"})
	f.service.queue.stop()
	registered := f.service.Registry
	f.service.Registry = nil
	_, err := f.service.Call("clusters.list", map[string]any{})
	f.service.Registry = registered
	if failure, ok := err.(*protocol.Error); !ok || failure.Kind != "INTERNAL_ERROR" {
		t.Fatalf("err = %v", err)
	}
	f.call("clusters.list", map[string]any{})
}
