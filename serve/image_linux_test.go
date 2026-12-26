package serve

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/MolCrafts/molq/protocol"
)

// farSSH makes a machine whose project directory is another one than here:
// "<root>/project" there is "<root>/machine" on this host.
const farSSH = `#!/bin/bash
root=ROOT
echo "$*" >> $root/ssh.log
while [ $# -gt 0 ]; do
  case "$1" in -o|-p|-l|-i|-J) shift 2;; --) shift; break;; -*) shift;; *) break;; esac
done
shift
export LC_ALL=C TMPDIR=/tmp
there="s#$root/project#$root/machine#g"
command=$(printf '%s' "$*" | sed "$there")
case $command in
rsync*) [ ! -f $root/slow ] || { echo 'connection lost' >&2; exit 255; }; exec sh -c "$command";;
esac
sed "$there" 2>/dev/null | sh -c "$command" | sed "s#$root/machine#$root/project#g"
exit "${PIPESTATUS[1]}"
`

func newImageFixture(t *testing.T, settings string) *machineFixture {
	t.Helper()
	if _, err := exec.LookPath("rsync"); err != nil {
		t.Skip("rsync is not installed")
	}
	f := newMachineFixture(t, settings, "box")
	f.write("bin/ssh", strings.ReplaceAll(farSSH, "ROOT", f.root))
	return f
}

func (f *machineFixture) imageJob(command, image string, resources map[string]any, mounts ...any) map[string]any {
	f.Helper()
	spec := map[string]any{"execution": map[string]any{
		"units":     []any{map[string]any{"id": "main", "command": map[string]any{"kind": "shell", "command": command}}},
		"container": map[string]any{"image": image, "mounts": append([]any{}, mounts...)},
	}}
	if resources != nil {
		spec["resources"] = resources
	}
	return mapValue(f.call("jobs.submit", map[string]any{"cluster": "box", "spec": spec, "project_root": f.project})["ref"])
}

func TestAJobRunsInItsOwnImage(t *testing.T) {
	f := newImageFixture(t, `{"gpu_budget":1}`)
	if err := os.MkdirAll(filepath.Join(f.root, "input/deep"), 0o755); err != nil {
		t.Fatal(err)
	}
	f.write("input/deep/data", "42")
	f.write("tool", "tool")
	mount := func(source, target string) map[string]any {
		return map[string]any{"source": filepath.Join(f.root, source), "target": filepath.Join(f.project, target)}
	}
	job := f.imageJob("cat "+f.project+"/in/deep/data "+f.project+"/bin/tool; mkdir out; echo result > out/file; ln -s /etc/passwd leak",
		"registry/task:1", map[string]any{"cpus_per_task": 2}, mount("input", "in"), mount("tool", "bin/tool"))
	done := f.awaitJob(job, "succeeded")
	// Its results are here as soon as it has ended.
	run := filepath.Join(".molq/jobs", stringField(job["run_id"]))
	if got := f.read(filepath.Join("project", run, "out/file")); got != "result" {
		t.Fatalf("result = %q, job = %#v", got, done)
	}
	left, _ := filepath.Glob(filepath.Join(f.project, run, "*"))
	if len(left) != 1 {
		t.Fatalf("files here: %v", left)
	}
	if log := f.call("logs.read", map[string]any{"ref": job})["text"]; log != "42tool" {
		t.Fatalf("log = %q", log)
	}
	if _, err := os.Stat(filepath.Join(f.project, "in")); !os.IsNotExist(err) {
		t.Fatal("a mount belongs on the machine only")
	}
	request := f.read("box.d/request.open")
	for _, part := range []string{`"image":"registry/task:1"`, `"cpus":2`, `"id":"molq-` + stringField(job["run_id"])} {
		if !strings.Contains(request, part) {
			t.Fatalf("request = %s, want %s", request, part)
		}
	}
	if strings.Contains(request, "gpus") {
		t.Fatalf("a job without GPUs opened some: %s", request)
	}
	f.until("closed after its job", func() bool {
		machines, _ := f.service.Registry.Machines(t.Context())
		return len(machines) == 1 && machines[0].State == ""
	})
	if state := f.state("box"); state != "closed" {
		t.Fatalf("the machine of the cluster = %s", state)
	}
	// Without resources a job gets a machine of the full size.
	f.awaitJob(f.imageJob("true", "registry/task:2", nil), "succeeded")
	if request := f.read("box.d/request.open"); !strings.Contains(request, `"cpus":1000000`) || !strings.Contains(request, `"gpus":1`) {
		t.Fatalf("request = %s", request)
	}
}

func TestABadImageEndsOnlyItsOwnJob(t *testing.T) {
	f := newImageFixture(t, `{}`)
	if err := os.Mkdir(filepath.Join(f.root, "machine"), 0o755); err != nil { // Only for a job of its own does molq make it.
		t.Fatal(err)
	}
	f.write("box.d/answer.status", `{"result":{"state":"opening"}}`)
	other := f.job("box", "true")
	f.until("asked for", func() bool { return f.read("box.d/made") != "" })
	f.write("box.d/answer.open", `{"error":{"kind":"INVALID_INPUT","message":"no such image","outcome":"not_applied","context":{}}}`)
	ref := f.imageJob("true", "registry/none:1", nil)
	failed := f.awaitJob(ref, "failed")
	_, err := f.service.Call("logs.read", map[string]any{"ref": ref})
	if err == nil || !strings.Contains(err.Error(), "has not run") {
		t.Fatalf("output of a job that never ran = %v", err)
	}
	if stringField(mapValue(mapValue(failed["native_diagnostic"])["error"])["message"]) != "no such image" {
		t.Fatalf("failed = %#v", failed)
	}
	if state := f.snapshot(other)["state"]; state != "queued" {
		t.Fatalf("the other job is %v", state)
	}
	if err := os.Remove(filepath.Join(f.root, "box.d/answer.status")); err != nil {
		t.Fatal(err)
	}
	f.awaitJob(other, "succeeded")
}

func TestAJobRunsUntilItsResultsAreHere(t *testing.T) {
	f := newImageFixture(t, `{}`)
	job := f.imageJob("until [ -e gate ]; do sleep 0.05; done; echo result > file", "registry/task:1", nil)
	f.awaitJob(job, "running")
	f.write("slow", "")
	run := filepath.Join(".molq/jobs", stringField(job["run_id"]))
	f.write(filepath.Join("machine", run, "gate"), "")
	var last map[string]any
	f.until("the job waits for its files", func() bool {
		last = f.snapshot(job)
		return last["raw_state"] == "MOLQ_FETCHING"
	})
	if last["state"] != "running" || last["terminal"] == true {
		t.Fatalf("snapshot = %#v", last)
	}
	if err := os.Remove(filepath.Join(f.root, "slow")); err != nil {
		t.Fatal(err)
	}
	f.awaitJob(job, "succeeded")
	if got := f.read(filepath.Join("project", run, "file")); got != "result" {
		t.Fatalf("result = %q", got)
	}
}

func TestAnImageNeedsAClusterThatOpensMachines(t *testing.T) {
	service, root := projectService(t)
	id := register(t, service, map[string]any{"name": "local", "scheduler": "shell"})
	spec := argvSpec()
	mapValue(spec["execution"])["container"] = map[string]any{"image": "registry/task:1"}
	for _, method := range []string{"jobs.validate", "jobs.submit"} {
		params := map[string]any{"cluster": id, "spec": spec}
		if method == "jobs.submit" {
			params["project_root"] = root
		}
		_, err := service.Call(method, params)
		if failure, ok := err.(*protocol.Error); !ok || failure.Kind != "INVALID_INPUT" || !strings.Contains(failure.Message, "image of its own") {
			t.Fatalf("%s = %v", method, err)
		}
	}
	service.Close()
	f := newImageFixture(t, `{}`)
	spec = argvSpec()
	mapValue(spec["execution"])["container"] = map[string]any{"image": "a:1", "mounts": []any{map[string]any{"source": f.root + "/absent", "target": "/x"}}}
	f.refuses("INVALID_INPUT", "jobs.submit", map[string]any{"cluster": "box", "project_root": f.project, "spec": spec})
}
