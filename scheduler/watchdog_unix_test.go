//go:build !windows

package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// fakeNvidiaSMI installs an nvidia-smi that runs body and records its arguments.
func fakeNvidiaSMI(t *testing.T, body string) string {
	t.Helper()
	bin := t.TempDir()
	script := "#!/bin/sh\necho \"$*\" > \"$(dirname \"$0\")/args\"\n" + body + "\n"
	if err := os.WriteFile(filepath.Join(bin, "nvidia-smi"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return bin
}

func gpuAt(utilization string) string { return "echo '0, GPU-abc, " + utilization + ", 100, 8000'" }

type watchdogOutcome struct {
	verdict map[string]any
	samples []string
	code    int
	elapsed time.Duration
}

// runWatchdogScript renders a one-unit plan with a 1-second GPU watchdog and
// runs it in dir. leader puts bash in its own process group, as batch
// schedulers and the Shell launcher do. It returns the exit code, counting a
// signal as 128+signal.
func runWatchdogScript(t *testing.T, dir, path, command, action string, leader bool, env ...string) int {
	t.Helper()
	spec := map[string]any{"execution": map[string]any{
		"units": []any{map[string]any{"id": "main", "command": map[string]any{"kind": "shell", "command": command}}},
		"plan":  map[string]any{"kind": "unit", "ref": "main"},
		"watchdog": map[string]any{"gpu": map[string]any{
			"interval_seconds": 1, "grace_seconds": 0, "idle_below_percent": 5, "idle_seconds": 1, "action": action,
		}},
	}}
	script, err := RenderExecution(spec, identityLaunch)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash")
	cmd.Dir, cmd.Stdin, cmd.WaitDelay = dir, strings.NewReader(script), time.Second
	cmd.Env = append([]string{"PATH=" + path, "HOME=" + t.TempDir()}, env...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: leader}
	err = cmd.Run()
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		if status, ok := exit.Sys().(syscall.WaitStatus); ok && status.Signaled() {
			return 128 + int(status.Signal())
		}
		return exit.ExitCode()
	} else if err != nil {
		t.Fatal(err)
	}
	return 0
}

// runWatchdog runs the script and reads back its verdict and samples.
func runWatchdog(t *testing.T, dir, path, command, action string, leader bool, env ...string) watchdogOutcome {
	t.Helper()
	started := time.Now()
	run := watchdogOutcome{code: runWatchdogScript(t, dir, path, command, action, leader, env...)}
	run.elapsed = time.Since(started)
	body, err := os.ReadFile(filepath.Join(dir, "watchdog"))
	if err != nil {
		t.Fatalf("no verdict: %v", err)
	}
	if err := json.Unmarshal(body, &run.verdict); err != nil {
		t.Fatalf("verdict %s: %v", body, err)
	}
	if samples, err := os.ReadFile(filepath.Join(dir, "gpu")); err == nil {
		run.samples = strings.Split(strings.TrimSpace(string(samples)), "\n")
	}
	if _, err := os.Stat(filepath.Join(dir, "watchdog.sample")); err == nil {
		t.Fatal("sample scratch file left behind")
	}
	return run
}

func TestGPUWatchdogVerdicts(t *testing.T) {
	system := "/usr/bin:/bin"
	fake := func(body string) string { return fakeNvidiaSMI(t, body) + ":" + system }
	idle, busy := fake(gpuAt("3")), fake(gpuAt("90"))
	// The second query hangs far longer than the plan.
	hung := fake(`[ -e "$(dirname "$0")/once" ] && exec sleep 60; touch "$(dirname "$0")/once"; ` + gpuAt("90"))
	owned := []string{"CUDA_VISIBLE_DEVICES=0"}
	for _, test := range []struct {
		name, path, command, action string
		leader                      bool
		env                         []string
		verdict, reason             string
		code                        int
	}{
		{"busy GPU", busy, "sleep 3", "terminate", true, owned, "not_idle", "", 0},
		{"idle is recorded", idle, "sleep 3", "record", true, nil, "idle", "", 0},
		{"idle is terminated", idle, "sleep 30", "terminate", true, owned, "terminated", "", 143},
		{"no group to terminate", idle, "sleep 3", "terminate", false, owned, "idle", "terminate unavailable: job script does not lead its process group", 0},
		{"terminate needs allocated GPUs", idle, "sleep 2", "terminate", true, nil, "unavailable", "terminate requires CUDA_VISIBLE_DEVICES from the allocation", 0},
		{"no nvidia-smi fails open", system, "sleep 1; exit 7", "terminate", true, owned, "unavailable", "nvidia-smi query failed", 7},
		{"no GPU listed", fake("true"), "sleep 1", "record", true, nil, "unavailable", "nvidia-smi listed no GPU", 0},
		{"no visible GPU", idle, "true", "terminate", true, []string{"CUDA_VISIBLE_DEVICES="}, "unavailable", "no visible GPU", 0},
		{"short plan", busy, "true", "record", true, nil, "not_idle", "", 0},
		{"hung query does not hold the job", hung, "sleep 2", "record", true, nil, "not_idle", "", 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			run := runWatchdog(t, t.TempDir(), test.path, test.command, test.action, test.leader, test.env...)
			reason, _ := run.verdict["reason"].(string)
			if run.verdict["verdict"] != test.verdict || reason != test.reason || run.code != test.code {
				t.Fatalf("verdict=%v code=%d", run.verdict, run.code)
			}
			if run.elapsed > 10*time.Second {
				t.Fatalf("job took %v", run.elapsed)
			}
		})
	}
}

func TestGPUWatchdogUnwritableRunDirectoryDoesNotHoldTheJob(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	started := time.Now()
	if code := runWatchdogScript(t, dir, fakeNvidiaSMI(t, gpuAt("90"))+":/usr/bin:/bin", "true", "record", true); code != 0 {
		t.Fatalf("code = %d", code)
	}
	if elapsed := time.Since(started); elapsed > 10*time.Second {
		t.Fatalf("job took %v", elapsed)
	}
}

func TestGPUWatchdogSamplesVisibleDevices(t *testing.T) {
	bin := fakeNvidiaSMI(t, gpuAt("90"))
	dir := t.TempDir()
	// Evidence from an earlier attempt of a requeued job is replaced.
	if err := os.WriteFile(filepath.Join(dir, "watchdog"), []byte(`{"verdict":"idle"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	run := runWatchdog(t, dir, bin+":/usr/bin:/bin", "sleep 1", "record", true, "CUDA_VISIBLE_DEVICES=1")
	args, err := os.ReadFile(filepath.Join(bin, "args"))
	if err != nil || !strings.HasPrefix(string(args), "-i 1 ") || run.verdict["devices"] != "1" {
		t.Fatalf("args=%q verdict=%v", args, run.verdict)
	}
	if len(run.samples) < 2 || run.samples[0] != "time\tindex\tuuid\tutilization_percent\tmemory_used_mib\tmemory_total_mib" ||
		!strings.HasSuffix(run.samples[1], "\t0\tGPU-abc\t90\t100\t8000") {
		t.Fatalf("samples=%q", run.samples)
	}
}
