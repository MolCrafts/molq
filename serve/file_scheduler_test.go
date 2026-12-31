package serve

import (
	"context"
	"os"
	"path/filepath"

	"github.com/MolCrafts/molq/scheduler"
)

// fileScheduler keeps jobs as files named after their ID: "R" (running) or "D"
// (ended), then the run directory. The Clusters of a test share them.
type fileScheduler struct {
	scheduler.Scheduler
	state, cluster string
}

func (f fileScheduler) read(id string) (scheduler.Job, bool) {
	body, err := os.ReadFile(filepath.Join(f.state, id))
	if err != nil || len(body) == 0 {
		return scheduler.Job{}, false
	}
	workdir := string(body[1:])
	job := scheduler.Job{NativeID: id, Incarnation: "uid-" + id, State: "running", Source: "queue",
		RawState: "JOB_STATE_RUNNING", Workdir: &workdir}
	if body[0] == 'D' {
		job.State, job.RawState = "succeeded", "JOB_STATE_ENDED"
	}
	return job, true
}

func (f fileScheduler) all(cluster string) []scheduler.Job {
	jobs := []scheduler.Job{}
	entries, _ := os.ReadDir(f.state)
	for _, entry := range entries {
		if job, ok := f.read(entry.Name()); ok && (cluster == "" || filepath.Ext(entry.Name()) == "."+cluster) {
			jobs = append(jobs, job)
		}
	}
	return jobs
}

func (f fileScheduler) Validate(map[string]any) error { return nil }

func (f fileScheduler) Submit(_ context.Context, _ map[string]any, directory string) (scheduler.Job, error) {
	id := "job-" + filepath.Base(directory) + "." + f.cluster
	if err := os.WriteFile(filepath.Join(f.state, id), []byte("R"+directory), 0o600); err != nil {
		return scheduler.Job{}, err
	}
	job, _ := f.read(id)
	return job, nil
}

func (f fileScheduler) RecoverSubmission(_ context.Context, lookup scheduler.SubmissionLookup) (scheduler.Job, error) {
	for _, job := range f.all("") {
		if *job.Workdir == lookup.Directory {
			return job, nil
		}
	}
	return scheduler.Job{}, os.ErrNotExist
}

func (f fileScheduler) QueryMany(_ context.Context, ids []string, _ string) (map[string]scheduler.Job, error) {
	jobs := map[string]scheduler.Job{}
	for _, id := range ids {
		if job, ok := f.read(id); ok {
			jobs[id] = job
		}
	}
	return jobs, nil
}

func (f fileScheduler) List(context.Context, string) ([]scheduler.Job, error) {
	return f.all(f.cluster), nil
}

func (f fileScheduler) Cancel(_ context.Context, job scheduler.Job) (map[string]any, error) {
	name := filepath.Join(f.state, job.NativeID)
	body, err := os.ReadFile(name)
	if err != nil {
		return nil, err
	}
	return map[string]any{"outcome": "accepted"}, os.WriteFile(name, append([]byte("D"), body[1:]...), 0o600)
}

func (fileScheduler) Receipts() bool { return false }
