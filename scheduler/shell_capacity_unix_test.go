//go:build linux

package scheduler

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/MolCrafts/molq/transport"
)

type capacityFixture struct {
	*testing.T
	shell   *Shell
	project string
}

func newCapacity(t *testing.T, cpus int) capacityFixture {
	t.Helper()
	for _, tool := range []string{"flock", "taskset", "lscpu"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skip("needs util-linux: " + tool)
		}
	}
	project, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	shell := NewShell(transport.Local{}, map[string]any{"capacity": map[string]any{"cpus": cpus, "memory_bytes": "1000"}})
	shell.state = filepath.Join(project, "state")
	return capacityFixture{t, shell, project}
}

func capacitySpec(name, command string, resources map[string]any) map[string]any {
	return map[string]any{
		"scheduling": map[string]any{"name": name}, "resources": resources,
		"execution": map[string]any{
			"units": []any{map[string]any{"id": "main", "command": map[string]any{"kind": "shell", "command": command}}},
			"plan":  map[string]any{"kind": "unit", "ref": "main"},
		},
	}
}

func (f capacityFixture) submit(name, command string, resources map[string]any) Job {
	f.Helper()
	return f.submitSpec(capacitySpec(name, command, resources))
}

func (f capacityFixture) submitSpec(spec map[string]any) Job {
	f.Helper()
	var id [16]byte
	_, _ = rand.Read(id[:])
	job, err := f.shell.Submit(context.Background(), spec, filepath.Join(f.project, ProjectJobs, hex.EncodeToString(id[:])))
	if err != nil {
		f.Fatal(err)
	}
	f.Cleanup(func() {
		if pid, err := strconv.Atoi(strings.Split(job.Incarnation, ":")[0]); err == nil {
			_ = syscall.Kill(-pid, syscall.SIGKILL)
		}
	})
	return job
}

func (f capacityFixture) await(job Job, state string) Job {
	f.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		jobs, err := f.shell.QueryMany(context.Background(), []string{job.NativeID}, f.project)
		if err != nil {
			f.Fatal(err)
		}
		if now := jobs[job.NativeID]; now.State == state {
			return now
		} else if time.Now().After(deadline) {
			stderr, _ := os.ReadFile(filepath.Join(f.project, ProjectJobs, job.NativeID, "stderr"))
			f.Fatalf("job stayed %q, want %q: %s", now.State, state, stderr)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (f capacityFixture) stdout(job Job) string {
	f.Helper()
	text, err := os.ReadFile(filepath.Join(f.project, ProjectJobs, job.NativeID, "stdout"))
	if err != nil {
		f.Fatal(err)
	}
	return strings.TrimSpace(string(text))
}

func TestCapacityQueuesInOrderAndGivesEachJobItsOwnCPU(t *testing.T) {
	f := newCapacity(t, 1)
	gate := filepath.Join(f.project, "gate")
	order := filepath.Join(f.project, "order")
	first := f.submit("first", "nproc; until [ -e "+gate+" ]; do sleep 0.05; done", map[string]any{"cpus_per_task": 1})
	f.await(first, "running")
	var waiting []Job
	for _, name := range []string{"b", "c", "d"} {
		job := f.submit(name, "echo "+name+" >> "+order, nil)
		if job = f.await(job, "queued"); job.StartedAt != nil || job.SubmittedAt == nil || job.Name == nil || *job.Name != name {
			t.Fatalf("queued job = %+v", job)
		}
		waiting = append(waiting, job)
		// A ticket is taken after the launch receipt; order follows tickets.
		for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
			if tickets, _ := filepath.Glob(filepath.Join(f.shell.state, "w.*")); len(tickets) == len(waiting) || time.Now().After(deadline) {
				break
			}
		}
	}
	listed, err := f.shell.List(context.Background(), "")
	if err != nil || len(listed) != 4 {
		t.Fatalf("listed %d jobs, %v", len(listed), err)
	}
	if err := os.WriteFile(gate, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if done := f.await(first, "succeeded"); done.EndedAt == nil || done.StartedAt == nil {
		t.Fatalf("finished job has no times: %+v", done)
	}
	for _, job := range waiting {
		f.await(job, "succeeded")
	}
	if text, _ := os.ReadFile(order); string(text) != "b\nc\nd\n" {
		t.Fatalf("order = %q", text)
	}
	if text := f.stdout(first); text != "1" {
		t.Fatalf("nproc = %q", text)
	}
	if left, _ := filepath.Glob(filepath.Join(f.shell.state, "[wrp].*")); len(left) != 0 {
		t.Fatalf("tickets left: %v", left)
	}
}

func TestCapacityServesTheHighestPriorityFirst(t *testing.T) {
	f := newCapacity(t, 1)
	f.shell.cluster["capacity"].(map[string]any)["bind"] = false
	first := f.submit("first", "sleep 60", nil)
	f.await(first, "running")
	plain := f.submit("plain", "sleep 60", nil)
	f.await(plain, "queued")
	spec := capacitySpec("urgent", "true", nil)
	spec["scheduling"].(map[string]any)["priority"] = 1000
	urgent := f.submitSpec(spec)
	f.await(urgent, "queued")
	pid, _ := strconv.Atoi(strings.Split(first.Incarnation, ":")[0])
	_ = syscall.Kill(-pid, syscall.SIGTERM)
	f.await(urgent, "succeeded")
	f.await(plain, "running")
}

func TestCapacityWithoutBindingCountsCPUsAndLeavesTheMachineOpen(t *testing.T) {
	f := newCapacity(t, 100_000) // more than any test machine has: only counted
	f.shell.cluster["capacity"].(map[string]any)["bind"] = false
	command := "taskset -pc $$ | sed 's/.*: //' > $MOLQ_TEST_OUT; sleep 60"
	out := filepath.Join(f.project, "affinity")
	first := f.submit("first", "MOLQ_TEST_OUT="+out+"; "+command, map[string]any{"cpus_per_task": 60_000})
	f.await(first, "running")
	second := f.submit("second", "true", map[string]any{"cpus_per_task": 40_001})
	third := f.submit("third", "true", map[string]any{"cpus_per_task": 1})
	f.await(second, "queued")
	f.await(third, "queued")
	own, err := exec.Command("sh", "-c", "taskset -pc $$ | sed 's/.*: //'").Output()
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		seen, _ := os.ReadFile(out)
		if string(seen) == string(own) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the job sees CPUs %q, the machine offers %q", seen, own)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if _, err := f.shell.Cancel(context.Background(), f.await(first, "running")); err != nil {
		t.Fatal(err)
	}
	f.await(second, "succeeded")
	f.await(third, "succeeded")
}

func TestCapacityCountsMemory(t *testing.T) {
	f := newCapacity(t, 1000)
	holder := f.submit("holder", "sleep 60", map[string]any{"memory_bytes": "600"})
	f.await(holder, "running")
	second := f.submit("second", "true", map[string]any{"memory_bytes": "600"})
	time.Sleep(500 * time.Millisecond)
	f.await(second, "queued")
	if _, err := f.shell.Cancel(context.Background(), f.await(holder, "running")); err != nil {
		t.Fatal(err)
	}
	f.await(holder, "cancelled")
	f.await(second, "succeeded")
}

func gpus(count int) []any {
	return []any{map[string]any{"kind": "gpu", "quantity": count}}
}

func TestCapacityGivesEachJobItsOwnGPUs(t *testing.T) {
	f := newCapacity(t, 1000)
	f.shell.cluster["capacity"].(map[string]any)["bind"] = false
	f.shell.cluster["capacity"].(map[string]any)["gpus"] = 3
	command := "echo \"${CUDA_VISIBLE_DEVICES-unset}\"; sleep 60"
	pair := f.submit("pair", command, map[string]any{"accelerators": gpus(2)})
	f.await(pair, "running")
	single := f.submit("single", command, map[string]any{"accelerators": gpus(1)})
	f.await(single, "running")
	waiting := f.submit("waiting", "echo $CUDA_VISIBLE_DEVICES", map[string]any{"accelerators": gpus(1)})
	f.await(waiting, "queued")
	pid, _ := strconv.Atoi(strings.Split(pair.Incarnation, ":")[0])
	_ = syscall.Kill(-pid, syscall.SIGKILL) // its ticket stays behind and must count for nothing
	f.await(waiting, "succeeded")
	none := f.submit("none", "echo \"[${CUDA_VISIBLE_DEVICES-unset}]\"", nil)
	f.await(none, "succeeded")
	for job, want := range map[string]string{f.stdout(pair): "0,1", f.stdout(single): "2", f.stdout(waiting): "0", f.stdout(none): "[]"} {
		if job != want {
			t.Errorf("GPUs = %q, want %q", job, want)
		}
	}
	if left, _ := filepath.Glob(filepath.Join(f.shell.state, "g.*")); len(left) != 1 {
		t.Fatalf("GPU records of ended jobs stay: %v", left)
	}
}

func TestCapacityLetsJobsPassOneThatWaitsForAGPU(t *testing.T) {
	f := newCapacity(t, 4)
	f.shell.cluster["capacity"].(map[string]any)["bind"] = false
	f.shell.cluster["capacity"].(map[string]any)["gpus"] = 1
	card := f.submit("card", "sleep 60", map[string]any{"accelerators": gpus(1)})
	f.await(card, "running")
	waiting := f.submit("waiting", "true", map[string]any{"accelerators": gpus(1), "cpus_per_task": 2})
	f.await(waiting, "queued")
	// Three CPUs are free, and the earlier job keeps its claim to two of them.
	f.await(f.submit("small", "true", nil), "succeeded")
	large := f.submit("large", "true", map[string]any{"cpus_per_task": 2})
	time.Sleep(500 * time.Millisecond)
	f.await(large, "queued")
	f.await(waiting, "queued")
	if _, err := f.shell.Cancel(context.Background(), f.await(card, "running")); err != nil {
		t.Fatal(err)
	}
	f.await(waiting, "succeeded")
	f.await(large, "succeeded")
}

func TestCapacityLetsAGPUJobNotPassALargerOne(t *testing.T) {
	f := newCapacity(t, 4)
	f.shell.cluster["capacity"].(map[string]any)["bind"] = false
	f.shell.cluster["capacity"].(map[string]any)["gpus"] = 1
	holder := f.submit("holder", "sleep 60", nil)
	f.await(holder, "running")
	whole := f.submit("whole", "true", map[string]any{"cpus_per_task": 4})
	f.await(whole, "queued")
	card := f.submit("card", "true", map[string]any{"accelerators": gpus(1)})
	time.Sleep(500 * time.Millisecond)
	f.await(card, "queued")
	if _, err := f.shell.Cancel(context.Background(), f.await(holder, "running")); err != nil {
		t.Fatal(err)
	}
	f.await(whole, "succeeded")
	f.await(card, "succeeded")
}

func TestCapacityWithoutGPUsLeavesTheVariableAlone(t *testing.T) {
	t.Setenv("CUDA_VISIBLE_DEVICES", "7")
	f := newCapacity(t, 1)
	if job := f.await(f.submit("x", "echo $CUDA_VISIBLE_DEVICES", nil), "succeeded"); f.stdout(job) != "7" {
		t.Fatalf("CUDA_VISIBLE_DEVICES = %q", f.stdout(job))
	}
}

func TestCapacityCancelsAWaitingJobAndForgetsAKilledOne(t *testing.T) {
	f := newCapacity(t, 1)
	holder := f.submit("holder", "sleep 60", nil)
	f.await(holder, "running")
	waiting := f.submit("waiting", "true", nil)
	if _, err := f.shell.Cancel(context.Background(), f.await(waiting, "queued")); err != nil {
		t.Fatal(err)
	}
	if job := f.await(waiting, "cancelled"); job.StartedAt != nil {
		t.Fatalf("a job cancelled in the queue started at %s", *job.StartedAt)
	}
	next := f.submit("next", "true", nil)
	pid, _ := strconv.Atoi(strings.Split(holder.Incarnation, ":")[0])
	_ = syscall.Kill(-pid, syscall.SIGKILL)
	f.await(next, "succeeded")
}

func TestCapacityTimeLimit(t *testing.T) {
	f := newCapacity(t, 1)
	job := f.await(f.submit("slow", "sleep 60", map[string]any{"time_limit_seconds": 1}), "timed_out")
	if job.FailureReason != "timeout" || job.ExitCode == nil || *job.ExitCode != 143 {
		t.Fatalf("timed out job = %+v", job)
	}
	quick := f.await(f.submit("quick", "exit 3", map[string]any{"time_limit_seconds": 600}), "failed")
	if *quick.ExitCode != 3 {
		t.Fatalf("exit = %d", *quick.ExitCode)
	}
	if stderr, _ := os.ReadFile(*quick.StderrPath); len(stderr) != 0 {
		t.Fatalf("stopping the limit wrote to the job's stderr: %s", stderr)
	}
}

func TestCapacityRejectsWhatOneMachineCannotRepresent(t *testing.T) {
	shell := NewShell(nil, map[string]any{"capacity": map[string]any{"cpus": 8, "memory_bytes": "1000"}})
	for name, test := range map[string]struct {
		resources, scheduling map[string]any
		accepted              bool
	}{
		"fits":        {map[string]any{"nodes": 1, "tasks": 2, "cpus_per_task": 4, "memory_bytes": "1000", "time_limit_seconds": 5}, map[string]any{"name": "x", "priority": 5}, true},
		"cpus":        {map[string]any{"tasks": 3, "cpus_per_task": 4}, nil, false},
		"memory":      {map[string]any{"memory_bytes": "1001"}, nil, false},
		"nodes":       {map[string]any{"nodes": 2}, nil, false},
		"accelerator": {map[string]any{"accelerators": []any{map[string]any{"kind": "gpu", "quantity": 1}}}, nil, false},
		"partition":   {nil, map[string]any{"partition": "cpu"}, false},
	} {
		spec := capacitySpec("x", "true", test.resources)
		if test.scheduling != nil {
			spec["scheduling"] = test.scheduling
		}
		if err := shell.Validate(spec); (err == nil) != test.accepted {
			t.Errorf("%s: %v", name, err)
		}
	}
	shell = NewShell(nil, map[string]any{"capacity": map[string]any{"cpus": 8, "gpus": 2}})
	for name, test := range map[string]struct {
		accelerator map[string]any
		accepted    bool
	}{
		"fits":  {map[string]any{"kind": "gpu", "quantity": 2, "scope": "node"}, true},
		"many":  {map[string]any{"kind": "gpu", "quantity": 3}, false},
		"model": {map[string]any{"kind": "gpu", "quantity": 1, "model": "a100"}, false},
		"share": {map[string]any{"kind": "nvidia_mps", "quantity": 50}, false},
	} {
		spec := capacitySpec("x", "true", map[string]any{"accelerators": []any{test.accelerator}})
		if err := shell.Validate(spec); (err == nil) != test.accepted {
			t.Errorf("%s: %v", name, err)
		}
	}
}
