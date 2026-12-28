//go:build !windows

package scheduler

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/transport"
)

const processRun = "cccccccccccccccccccccccccccccccc"

// inEachShell runs a test with every POSIX shell of this machine as sh.
func inEachShell(t *testing.T, test func(t *testing.T, bin string)) {
	for _, name := range []string{"dash", "bash", "busybox"} {
		program, err := exec.LookPath(name)
		if err != nil {
			continue
		}
		t.Run(name, func(t *testing.T) {
			bin := t.TempDir()
			if name == "busybox" {
				err = exec.Command(program, "--install", "-s", bin).Run()
			} else {
				err = os.Symlink(program, filepath.Join(bin, "sh"))
			}
			if err != nil {
				t.Skip(err)
			}
			t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
			test(t, bin)
		})
	}
}

func tool(t *testing.T, bin, name, body string) {
	t.Helper()
	file := filepath.Join(bin, name)
	_ = os.Remove(file) // It can be a link to busybox itself.
	if err := os.WriteFile(file, []byte("#!/bin/sh\n"+body+"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
}

func startShellJob(t *testing.T, command string) (shell *Shell, project string, job Job, pid int) {
	t.Helper()
	project, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	shell = NewShell(transport.Local{}, map[string]any{})
	spec := specWith(nil, nil, nil)
	spec["execution"].(map[string]any)["units"].([]any)[0].(map[string]any)["command"] = map[string]any{"kind": "shell", "command": command}
	if job, err = shell.Submit(t.Context(), spec, filepath.Join(project, ProjectJobs, processRun)); err != nil {
		t.Fatal(err)
	}
	pid, _ = strconv.Atoi(strings.Split(job.Incarnation, ":")[0])
	t.Cleanup(func() { _ = syscall.Kill(-pid, syscall.SIGKILL) })
	return shell, project, job, pid
}

func shellJob(t *testing.T, shell *Shell, project string) Job {
	t.Helper()
	jobs, err := shell.QueryMany(t.Context(), []string{processRun}, project)
	if err != nil {
		t.Fatal(err)
	}
	return jobs[processRun]
}

func TestShellJobIsKnownInEveryTimeZoneAndOnItsOwnMachineOnly(t *testing.T) {
	inEachShell(t, func(t *testing.T, bin string) {
		t.Setenv("TZ", "UTC")
		shell, project, job, pid := startShellJob(t, "sleep 60")
		t.Setenv("TZ", "Asia/Tokyo")
		t.Setenv("LC_ALL", "C")
		if now := shellJob(t, shell, project); now.State != "running" || now.Incarnation != job.Incarnation {
			t.Fatalf("in another time zone: %+v", now)
		}
		// Another login node: its own name, no ID of a start in common, and another
		// process, or none, under the number of the job.
		launch := filepath.Join(project, ProjectJobs, processRun, "launch")
		receipt, err := os.ReadFile(launch)
		if err != nil {
			t.Fatal(err)
		}
		lines := strings.Split(string(receipt), "\n")
		lines[1] = "ticks-1"
		if err := os.WriteFile(launch, []byte(strings.Join(lines, "\n")), 0o600); err != nil {
			t.Fatal(err)
		}
		tool(t, bin, "uname", "echo login2")
		tool(t, bin, "sysctl", "exit 1")
		now := shellJob(t, shell, project)
		if now.State != "unknown" || now.RawState != OtherHost || now.NativeDiagnostic["host"] == "" {
			t.Fatalf("from another machine: %+v", now)
		}
		_, err = shell.Cancel(t.Context(), now)
		failure, _ := err.(*protocol.Error)
		if failure == nil || failure.Kind != "CANCEL_REJECTED" || !strings.Contains(failure.Message, stringField(now.NativeDiagnostic["host"])) {
			t.Fatalf("cancel from another machine: %#v", err)
		}
		_ = os.Remove(filepath.Join(bin, "uname"))
		_ = os.Remove(filepath.Join(bin, "sysctl"))
		if err := os.WriteFile(launch, receipt, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := syscall.Kill(-pid, syscall.SIGKILL); err != nil {
			t.Fatal(err)
		}
		for range 100 {
			if now = shellJob(t, shell, project); now.State != "running" {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if now.State != "unknown" || now.RawState != noProcess {
			t.Fatalf("killed: %+v", now)
		}
	})
}

// Jobs of the version before run on while molq is replaced.
func TestShellReadsTheReceiptOfTheVersionBefore(t *testing.T) {
	inEachShell(t, func(t *testing.T, _ string) {
		// Under sh, so that the ps of this shell answers.
		if exec.Command("sh", "-c", `ps -p "$1" -o lstart=`, "sh", strconv.Itoa(os.Getpid())).Run() != nil {
			t.Skip("this ps has no lstart, which the version before needed")
		}
		shell, project, _, pid := startShellJob(t, "sleep 60")
		launch := filepath.Join(project, ProjectJobs, processRun, "launch")
		out, err := exec.Command("sh", "-c", `LC_ALL=C ps -p "$1" -o lstart=; uname -n`, "sh", strconv.Itoa(pid)).Output()
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(launch, []byte(strconv.Itoa(pid)+"\n"+string(out)), 0o600); err != nil {
			t.Fatal(err)
		}
		job := shellJob(t, shell, project)
		if job.State != "running" {
			t.Fatalf("%+v", job)
		}
		if _, err := shell.Cancel(t.Context(), job); err != nil {
			t.Fatal(err)
		}
	})
}

func TestCancelKillsWhatIgnoresTERM(t *testing.T) {
	t.Parallel()
	shell, project, job, _ := startShellJob(t, "trap '' TERM; sleep 60 & echo $! > child; while :; do sleep 1; done")
	child := filepath.Join(project, ProjectJobs, processRun, "child")
	var stubborn int
	for range 100 {
		text, _ := os.ReadFile(child)
		if stubborn, _ = strconv.Atoi(strings.TrimSpace(string(text))); stubborn > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	started := time.Now()
	if _, err := shell.Cancel(t.Context(), job); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("cancel took %v", elapsed)
	}
	for now := job; time.Since(started) < 25*time.Second; time.Sleep(200 * time.Millisecond) {
		if now = shellJob(t, shell, project); now.State == "cancelled" && syscall.Kill(stubborn, 0) != nil {
			return
		}
	}
	t.Fatalf("after 25 s: %+v, child alive: %v", shellJob(t, shell, project), syscall.Kill(stubborn, 0) == nil)
}

func TestRunDirectoryIsReusedOnlyWhenEmpty(t *testing.T) {
	inEachShell(t, func(t *testing.T, _ string) {
		project, err := filepath.EvalSymlinks(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		c := core{transport: transport.Local{}}
		run := filepath.Join(project, ProjectJobs, processRun)
		for range 2 {
			if err := c.prepareRun(t.Context(), run, []int{0, 3}); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(run, "3", "stdout"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := c.prepareRun(t.Context(), run, []int{0, 3}); kindOf(err) != "FILE_UNAVAILABLE" {
			t.Fatalf("a directory with a file: %v", err)
		}
		elsewhere := t.TempDir()
		link := filepath.Join(project, ProjectJobs, strings.Repeat("d", 32))
		if err := os.Symlink(elsewhere, link); err != nil {
			t.Fatal(err)
		}
		if err := c.prepareRun(t.Context(), link, nil); kindOf(err) != "FILE_UNAVAILABLE" {
			t.Fatalf("a link: %v", err)
		}
	})
}

// The real shell text of a submission runs here; only sbatch is a stand-in.
func TestSlurmSubmissionOnTheTarget(t *testing.T) {
	inEachShell(t, func(t *testing.T, bin string) {
		project, err := filepath.EvalSymlinks(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		seen := filepath.Join(project, "seen")
		tool(t, bin, "sbatch", `{ env | grep '^SBATCH_' | sort; umask; for last do :; done; tail -n 1 "$last"; } > '`+seen+`'; exit 255`)
		for name, value := range map[string]string{"SBATCH_TIMELIMIT": "1", "SBATCH_PARTITION": "debug", "SBATCH_ACCOUNT": "mine", "SBATCH_EXPORT": "NONE"} {
			t.Setenv(name, value)
		}
		previous := syscall.Umask(0o027)
		defer syscall.Umask(previous)
		slurm := NewSlurm(transport.Local{}, map[string]any{})
		spec := specWith(nil, map[string]any{"partition": "gpu"}, nil)
		_, err = slurm.Submit(t.Context(), spec, filepath.Join(project, ProjectJobs, processRun))
		failure, _ := err.(*protocol.Error)
		if failure == nil || failure.Kind != "SUBMISSION_REJECTED" || failure.Context["returncode"] != 254 {
			t.Fatalf("a refusal with exit code 255: %#v", err)
		}
		script, _ := slurm.render(spec, nil)
		lines := strings.Split(strings.TrimSpace(script), "\n")
		text, _ := os.ReadFile(seen)
		got := strings.Split(strings.TrimSpace(string(text)), "\n")
		want := []string{"SBATCH_ACCOUNT=mine", "SBATCH_EXPORT=NONE", "0027", lines[len(lines)-1]}
		if len(got) == 4 {
			got[2] = "0" + strings.TrimLeft(got[2], "0")
			want[2] = "027"
		}
		if !slices.Equal(got, want) {
			t.Fatalf("sbatch saw %q, want %q", got, want)
		}
		// A script cut off on the way never reaches sbatch.
		_ = os.Remove(seen)
		_, err = slurm.nativeWithLabel(t.Context(), []string{"sh", "-c", stageScript + `sbatch "$molq_script"`, "sh", "100"}, "sbatch", true, []byte("short"), true)
		if _, statErr := os.Stat(seen); err == nil || statErr == nil {
			t.Fatalf("a truncated script was submitted: %v", err)
		}
	})
}

// The tests of a capacity need Linux; this much can be said anywhere.
func TestCapacityScriptIsValidBash(t *testing.T) {
	shell := NewShell(nil, map[string]any{"capacity": map[string]any{"cpus": 8, "gpus": 1}})
	spec := specWith(map[string]any{"time_limit_seconds": 60}, map[string]any{"name": "x"}, nil)
	spec["execution"].(map[string]any)["watchdog"] = map[string]any{"gpu": map[string]any{"action": "record", "interval_seconds": 5}}
	script, err := shell.Render(spec, "/p")
	if err != nil {
		t.Fatal(err)
	}
	command := exec.Command("bash", "-n")
	command.Stdin = strings.NewReader(script)
	if output, err := command.CombinedOutput(); err != nil || len(output) != 0 {
		t.Fatalf("%v: %s", err, output)
	}
}
