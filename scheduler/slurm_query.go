package scheduler

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/MolCrafts/molq/protocol"
)

// slurmEnvironment is the start of a submission. An SBATCH_* variable of the
// account wins over the options in a job script, so the ones that change the job
// go. What only fills a gap stays: the exported environment, the workload
// characterization key, and a placement that the request leaves open.
func slurmEnvironment(spec map[string]any) string {
	keep := []string{"SBATCH_EXPORT", "SBATCH_WCKEY"}
	for _, field := range []string{"partition", "account", "qos", "reservation"} {
		if stringField(mapAny(spec["scheduling"])[field]) == "" {
			keep = append(keep, "SBATCH_"+strings.ToUpper(field))
		}
	}
	return `for molq_name in $(env | sed -n 's/^\(SBATCH_[A-Za-z0-9_]*\)=.*/\1/p'); do
  case "$molq_name" in ` + strings.Join(keep, "|") + `) ;; *) unset "$molq_name";; esac
done
`
}

// squeue asks the live queue. Variables that filter the answer would hide jobs,
// and a list of array elements must not be cut short.
func squeue(arguments ...string) []string {
	argv := []string{"env"}
	for _, name := range []string{"STATES", "PARTITION", "USERS", "ACCOUNT", "NAMES", "QOS", "LICENSES"} {
		argv = append(argv, "-u", "SQUEUE_"+name)
	}
	return append(append(argv, "SLURM_BITSTR_LEN=0", "squeue"), arguments...)
}

// accountingOff reports that this Slurm keeps no history, so sacct cannot know
// a job that the queue has forgotten.
func accountingOff(err error) bool {
	failure, ok := err.(*protocol.Error)
	return ok && containsAny(stringField(failure.Context["stderr"]), []string{"accounting storage is disabled"})
}

func (s *Slurm) QueryMany(ctx context.Context, ids []string, _ string) (map[string]Job, error) {
	return inChunks(ids, queryChunk, func(ids []string) (map[string]Job, error) { return s.query(ctx, ids) })
}

// query asks the queue first and the accounting for the rest.
func (s *Slurm) query(ctx context.Context, ids []string) (map[string]Job, error) {
	live, err := s.queue(ctx, ids)
	if live == nil {
		return nil, err
	}
	jobs, unclear := distinct(live, "queue")
	if err == nil {
		err = unclear
	}
	if missing := lacking(ids, jobs); len(missing) > 0 {
		ended, historyErr := s.accounting(ctx, missing)
		if accountingOff(historyErr) {
			// The controller itself remembers an ended job for a few minutes.
			live, historyErr = s.queue(ctx, missing, "--states=all")
			ended, unclear = distinct(live, "queue")
			if historyErr == nil {
				historyErr = unclear
			}
		}
		maps.Copy(jobs, ended)
		if err == nil || oversized(historyErr) {
			err = historyErr
		}
	}
	out := map[string]Job{}
	for _, id := range ids {
		if job, ok := jobs[id]; ok {
			out[id] = job
		}
	}
	if len(out) == len(ids) {
		err = nil
	}
	return out, err
}

// queue returns the readable jobs together with an error about others. No list
// at all means that the queue did not answer.
func (s *Slurm) queue(ctx context.Context, ids []string, options ...string) ([]Job, error) {
	argv := squeue(slices.Concat(options, []string{"--array", "--json", "--jobs", strings.Join(ids, ",")})...)
	result, err := s.run(ctx, argv, "squeue", false, nil, false)
	if err != nil {
		return nil, err
	}
	if result.ReturnCode == 1 && strings.Contains(string(result.Stderr), "Invalid job id specified") {
		return []Job{}, nil // one unknown ID; among several, Slurm leaves it out
	}
	if result.ReturnCode != 0 {
		return nil, s.failed(result, "squeue", false)
	}
	return parseSlurmJobs(result.Text(), "queue", askedElements(ids))
}

func (s *Slurm) accounting(ctx context.Context, ids []string) (map[string]Job, error) {
	text, err := s.native(ctx, []string{"sacct", "--json", "--duplicates", "--jobs", strings.Join(ids, ",")}, false, nil, false)
	if err != nil {
		return nil, err
	}
	jobs, err := parseSlurmJobs(text, "accounting", askedElements(ids))
	known, unclear := distinct(jobs, "accounting")
	if err == nil {
		err = unclear
	}
	return known, err
}

// mine returns the jobs of this user in the live queue. It asks for the IDs
// first, because the full records of a long queue exceed one answer.
func (s *Slurm) mine(ctx context.Context, options ...string) ([]Job, error) {
	text, err := s.nativeWithLabel(ctx, squeue(slices.Concat([]string{"--me"}, options, []string{"--noheader", "--format=%i"})...), "squeue", false, nil, false)
	if err != nil {
		return nil, err
	}
	single, grouped, problem := listedIDs(text)
	ask := func(ids []string) (map[string]Job, error) {
		live, err := s.queue(ctx, ids, options...)
		jobs, unclear := distinct(live, "queue")
		if err == nil {
			err = unclear
		}
		return jobs, err
	}
	// The waiting elements of an array share one record, so more fit an answer.
	jobs, err := inChunks(single, queryChunk, ask)
	waiting, waitingErr := inChunks(grouped, 16*queryChunk, ask)
	maps.Copy(jobs, waiting)
	for _, other := range []error{waitingErr, problem} {
		if err == nil {
			err = other
		}
	}
	return slices.AppendSeq([]Job{}, maps.Values(jobs)), err
}

// listedIDs reads a listing of job IDs. grouped are the waiting elements that one
// line stands for, like 42_[0-7]; problem is about a line that cannot be read.
func listedIDs(text string) (single, grouped []string, problem error) {
	for _, id := range strings.Fields(text) {
		parent, expression, group := strings.Cut(id, "_[")
		if !group {
			single = append(single, id)
			continue
		}
		spans, err := parseArrayGroup(expression)
		var indices []int
		if err == nil {
			indices, err = spans.all()
		}
		if err != nil && problem == nil {
			problem = err
		}
		for _, index := range indices {
			grouped = append(grouped, parent+"_"+stringField(index))
		}
	}
	return single, grouped, problem
}

func (s *Slurm) List(ctx context.Context, _ string) ([]Job, error) {
	return s.mine(ctx)
}

func (s *Slurm) History(ctx context.Context, ids []string) (map[string]Job, error) {
	return inChunks(ids, queryChunk, func(ids []string) (map[string]Job, error) { return s.accounting(ctx, ids) })
}

func (s *Slurm) HistoryRange(ctx context.Context, since, until time.Time) ([]Job, error) {
	if until.Nanosecond() != 0 {
		until = until.Truncate(time.Second).Add(time.Second)
	}
	argv := []string{"sacct", "--json", "--allocations", "--duplicates", "--starttime", since.UTC().Format("2006-01-02T15:04:05"), "--endtime", until.UTC().Format("2006-01-02T15:04:05")}
	command := "exec env TZ=UTC " + joinStrings(argv) + ` --user="$(id -un)"`
	text, err := s.native(ctx, []string{"sh", "-c", command}, false, nil, false)
	if err != nil {
		return nil, err
	}
	return parseSlurmJobs(text, "accounting", everyElement)
}

// distinct returns one record per ID. Accounting can hold several of a requeued
// job, and of a number that Slurm used again; the latter are left out.
func distinct(jobs []Job, source string) (map[string]Job, error) {
	out := map[string]Job{}
	unclear := map[string]bool{}
	for _, job := range jobs {
		previous, seen := out[job.NativeID]
		switch {
		case !seen || previous.Incarnation == job.Incarnation:
			out[job.NativeID] = job
		case source != "accounting" || !restarted(previous, job):
			unclear[job.NativeID] = true
		case job.Incarnation > previous.Incarnation:
			out[job.NativeID] = job
		}
	}
	if len(unclear) == 0 {
		return out, nil
	}
	ids := make([]string, 0, len(unclear))
	for id := range unclear {
		delete(out, id)
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return out, protocol.Fail("JOB_IDENTITY_UNVERIFIABLE", "Multiple incarnations match native ID; use historical range query", map[string]any{"native_ids": ids})
}

// restarted reports that two records are runs of one requeued molq job.
func restarted(a, b Job) bool {
	if a.Workdir == nil || b.Workdir == nil || *a.Workdir != *b.Workdir {
		return false
	}
	project, _ := RunLocation(*a.Workdir)
	first, firstOK := protocol.Int(a.NativeDiagnostic["restart_cnt"])
	second, secondOK := protocol.Int(b.NativeDiagnostic["restart_cnt"])
	return project != "" && firstOK && secondOK && first != second && (second > first) == (b.Incarnation > a.Incarnation)
}

// parseSlurmJobs returns the readable jobs together with an error about the
// rest; without a readable answer there is no list at all.
func parseSlurmJobs(text, source string, pick elements) ([]Job, error) {
	var data struct {
		Errors   any              `json:"errors"`
		Warnings any              `json:"warnings"`
		Jobs     []map[string]any `json:"jobs"`
	}
	partial := protocol.Fail("SCHEDULER_UNAVAILABLE", "Invalid/partial Slurm JSON response", nil)
	if err := json.Unmarshal([]byte(text), &data); err != nil || data.Jobs == nil || nonempty(data.Errors) {
		return nil, partial
	}
	jobs := make([]Job, 0, len(data.Jobs))
	var problem error
	if slurmWarningsPartial(data.Warnings, source, len(data.Jobs)) {
		partial.Context = map[string]any{"warnings": data.Warnings}
		problem = partial
	}
	for _, row := range data.Jobs {
		found, err := slurmJobs(row, source, pick)
		if err != nil && problem == nil {
			problem = protocol.Fail("SCHEDULER_UNAVAILABLE", "Slurm reported a job that molq cannot read", map[string]any{"native_id": stringField(row["job_id"]), "detail": err.Error()})
		}
		jobs = append(jobs, found...)
	}
	return jobs, problem
}

func slurmWarningsPartial(warnings any, source string, jobs int) bool {
	if !nonempty(warnings) {
		return false
	}
	// Slurm 25.05 squeue emits this warning for a successful empty queue.
	// Restrict the exception to the observed complete response; other warnings
	// can indicate partial results and must not turn missing jobs into absence.
	items, ok := warnings.([]any)
	if !ok || source != "queue" || jobs != 0 || len(items) != 1 {
		return true
	}
	item, ok := items[0].(map[string]any)
	return !ok || len(item) != 2 || item["description"] != "Zero jobs to dump" || item["source"] != ""
}
