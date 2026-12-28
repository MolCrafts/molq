package scheduler

import (
	"context"
	"encoding/json"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/transport"
)

var pbsDependencies = map[string]string{"after": "afterany", "after_success": "afterok", "after_failure": "afternotok"}

// PBS maps one allocation onto OpenPBS qsub, qstat and qdel.
type PBS struct{ core }

// NewPBS binds one PBS destination.
func NewPBS(target transport.Transport, cluster map[string]any) *PBS {
	return &PBS{core{
		transport: target, cluster: cluster, unclear: []string{"Batch protocol error"},
		hint: "OpenPBS forgets a job when it ends unless the site sets the server attribute job_history_enable to True",
	}}
}

func (p *PBS) Validate(spec map[string]any) error {
	if err := p.validate(spec); err != nil {
		return err
	}
	if _, ok := mapAny(spec["scheduling"])["comment"]; ok {
		return unsupported("PBS has no exact user comment mapping")
	}
	if p.cluster["pbs_dialect"] != "openpbs" {
		return unsupported("PBS requires explicit pbs_dialect=openpbs for JSON/select semantics")
	}
	resources, scheduling := mapAny(spec["resources"]), mapAny(spec["scheduling"])
	if _, err := memoryMiB(resources); err != nil {
		return err
	}
	nodes, tasks := defaultInt(resources["nodes"], 1), defaultInt(resources["tasks"], 1)
	if err := layout(spec); err != nil {
		return err
	}
	if tasks%nodes != 0 {
		return unsupported("OpenPBS requires evenly distributed tasks across requested nodes")
	}
	for _, key := range []string{"qos", "reservation", "exclusive"} {
		if _, ok := scheduling[key]; ok {
			return unsupported("These scheduling intents have no configured PBS mapping")
		}
	}
	accelerators := anySlice(resources["accelerators"])
	if len(accelerators) > 1 {
		return unsupported("Multiple accelerator requests have no exact PBS mapping")
	}
	for _, item := range accelerators {
		acc := mapAny(item)
		if acc["kind"] != "gpu" || acc["scope"] != "per_node" || acc["model"] != nil {
			return unsupported("OpenPBS supports only per-node GPU counts in this mapping")
		}
	}
	for _, item := range anySlice(scheduling["dependencies"]) {
		if _, ok := pbsDependencies[stringField(mapAny(item)["condition"])]; !ok {
			return unsupported("Dependency condition has no exact PBS mapping")
		}
	}
	return nil
}

func (p *PBS) Render(spec map[string]any, directory string) (string, error) {
	if err := p.Validate(spec); err != nil {
		return "", err
	}
	resources, scheduling := mapAny(spec["resources"]), mapAny(spec["scheduling"])
	nodes, tasks, cpus := defaultInt(resources["nodes"], 1), defaultInt(resources["tasks"], 1), defaultInt(resources["cpus_per_task"], 1)
	chunk := "select=" + strconv.Itoa(nodes) + ":ncpus=" + strconv.Itoa(tasks/nodes*cpus) + ":mpiprocs=" + strconv.Itoa(tasks/nodes) + ":ompthreads=" + strconv.Itoa(cpus)
	if memory, err := memoryMiB(resources); err != nil {
		return "", err
	} else if memory != "" {
		chunk += ":mem=" + memory + "mb"
	}
	for _, item := range anySlice(resources["accelerators"]) {
		chunk += ":ngpus=" + strconv.Itoa(defaultInt(mapAny(item)["quantity"], 0))
	}
	directives := []string{"-l " + chunk, "-j oe", "-o " + quote(path.Join(directory, schedulerLog)), "-r n"}
	if nodes > 1 {
		// Without it PBS may put several chunks on one host.
		directives = append(directives, "-l place=scatter")
	}
	if seconds, ok := protocol.Int(resources["time_limit_seconds"]); ok {
		directives = append(directives, "-l walltime="+strconv.Itoa(seconds/3600)+":"+two(seconds%3600/60)+":"+two(seconds%60))
	}
	for _, pair := range []struct{ field, flag string }{{"name", "N"}, {"partition", "q"}, {"account", "A"}} {
		if value, ok := scheduling[pair.field].(string); ok && value != "" {
			directives = append(directives, "-"+pair.flag+" "+value)
		}
	}
	if priority, _ := protocol.Int(scheduling["priority"]); priority > 0 {
		directives = append(directives, "-p "+strconv.Itoa(priority))
	}
	if edges := anySlice(scheduling["dependencies"]); len(edges) > 0 {
		parts := make([]string, len(edges))
		for i, item := range edges {
			edge := mapAny(item)
			parts[i] = pbsDependencies[stringField(edge["condition"])] + ":" + stringField(mapAny(edge["ref"])["native_id"])
		}
		directives = append(directives, "-W depend="+strings.Join(parts, ","))
	}
	body, err := RenderExecution(spec, p.launch)
	if err != nil {
		return "", err
	}
	return "#!/usr/bin/env bash\n" + prefix("#PBS ", directives) + ownOutput(directory) + body, nil
}

func (p *PBS) Submit(ctx context.Context, spec map[string]any, directory string) (Job, error) {
	if err := p.prepareRun(ctx, directory, nil); err != nil {
		return Job{}, err
	}
	script, err := p.Render(spec, directory)
	if err != nil {
		return Job{}, err
	}
	text, err := p.submitScript(ctx, "qsub", `qsub "$molq_script"`, script)
	if err != nil {
		return Job{}, err
	}
	identity := strings.TrimSpace(text)
	if identity == "" || len(identity) > 256 || strings.ContainsAny(identity, " \t\r\n") {
		return Job{}, protocol.FailOutcome("OUTCOME_UNKNOWN", "Unparseable accepted PBS identity", "unknown", nil)
	}
	return p.accepted(ctx, p.QueryMany, identity)
}

func (p *PBS) QueryMany(ctx context.Context, ids []string, _ string) (map[string]Job, error) {
	return inChunks(ids, queryChunk, func(ids []string) (map[string]Job, error) {
		jobs, ended, err := p.qstat(ctx, ids, "queue")
		if len(ended) > 0 {
			history, _, historyErr := p.qstat(ctx, ended, "accounting", "-x")
			maps.Copy(jobs, history)
			if err == nil || oversized(historyErr) {
				err = historyErr
			}
		}
		return jobs, err
	})
}

// qstat asks about single jobs and returns also the ones that only the job
// history can answer for. It ends with the error of one job and answers for the
// others all the same. Its dates are texts in the time zone of the caller.
func (p *PBS) qstat(ctx context.Context, ids []string, source string, options ...string) (jobs map[string]Job, ended []string, err error) {
	argv := slices.Concat([]string{"env", "TZ=UTC", "qstat"}, options, []string{"-f", "-F", "json"}, ids)
	result, err := p.run(ctx, argv, "qstat", false, nil, false)
	if err != nil {
		return nil, nil, err
	}
	jobs, err = parsePBS(result.Text(), source)
	if result.ReturnCode == 0 && err != nil {
		return nil, nil, err
	}
	err = nil
	for _, id := range lacking(ids, jobs) {
		reason := explained(string(result.Stderr), id)
		switch {
		case strings.Contains(reason, "unknown job id"):
		case result.ReturnCode == 0 || strings.Contains(reason, "has finished"):
			ended = append(ended, id)
		default:
			err = p.failed(result, "qstat", false)
		}
	}
	return jobs, ended, err
}

// own returns the IDs of this user's jobs, also of the ended ones that the
// server remembers.
func (p *PBS) own(ctx context.Context, ended bool) ([]string, error) {
	argv := []string{"sh", "-c", `qselect "$@" -u "$(id -un)"`, "sh"}
	if ended {
		text, err := p.nativeWithLabel(ctx, append(argv, "-x"), "qselect", false, nil, false)
		failure, ok := err.(*protocol.Error)
		if !ok || !containsAny(stringField(failure.Context["stderr"]), []string{"not configured to maintain job history"}) {
			return strings.Fields(text), err
		}
	}
	text, err := p.nativeWithLabel(ctx, argv, "qselect", false, nil, false)
	return strings.Fields(text), err
}

func (p *PBS) List(ctx context.Context, _ string) ([]Job, error) {
	ids, err := p.own(ctx, false)
	if err != nil {
		return nil, err
	}
	jobs, err := p.QueryMany(ctx, ids, "")
	return unfinished(jobs), err
}

func (p *PBS) History(ctx context.Context, ids []string) (map[string]Job, error) {
	return p.QueryMany(ctx, ids, "")
}

func (p *PBS) Cancel(ctx context.Context, job Job) (map[string]any, error) {
	return p.cancel(ctx, job, "qdel")
}

var pbsStates = map[string]string{"Q": "queued", "H": "queued", "W": "queued", "T": "queued", "R": "running", "E": "running", "S": "running", "B": "running"}

// Substates of an ended job, and the statuses OpenPBS gives to a job that it
// stopped itself. A status from 256 is a signal.
const (
	pbsTerminated    = 91
	pbsFailed        = 93
	pbsKilledVmem    = -26
	pbsKilledMem     = -27
	pbsKilledCPUTime = -28
	pbsKilledTime    = -29
	pbsSignal        = 256
	pbsSIGTERM       = pbsSignal + 15
)

// pbsEnd explains how an ended job ended. One that was deleted before it ran, or
// that PBS could not run, has no exit status.
func pbsEnd(row map[string]any) (state, reason string, code *int) {
	status, ran := protocol.Int(row["Exit_status"])
	substate, _ := protocol.Int(row["substate"])
	switch {
	case !ran && substate == pbsFailed:
		return "failed", "failed", nil
	case !ran:
		return "cancelled", "cancelled", nil
	case status >= pbsSignal:
		signal := 128 + status - pbsSignal
		code = &signal
	case status >= 0:
		code = &status
	}
	switch {
	case status == 0:
		return "succeeded", "", code
	case status == pbsKilledTime || status == pbsKilledCPUTime:
		return "timed_out", "timeout", code
	case status == pbsKilledMem || status == pbsKilledVmem:
		return "failed", "out_of_memory", code
	case status == pbsSIGTERM || substate == pbsTerminated:
		return "cancelled", "cancelled", code
	}
	return "failed", "failed", code
}

func parsePBS(text, source string) (map[string]Job, error) {
	var data struct {
		Timestamp any                       `json:"timestamp"`
		Jobs      map[string]map[string]any `json:"Jobs"`
	}
	// An answer about no job is an envelope without Jobs.
	if err := json.Unmarshal([]byte(text), &data); err != nil || (data.Jobs == nil && data.Timestamp == nil) {
		return map[string]Job{}, protocol.Fail("SCHEDULER_UNAVAILABLE", "Invalid PBS JSON response", nil)
	}
	jobs := map[string]Job{}
	for identity, row := range data.Jobs {
		raw := stringField(row["job_state"])
		state, reason := pbsStates[raw], ""
		var code *int
		var diagnostic map[string]any
		switch {
		case raw == "F" || raw == "C":
			state, reason, code = pbsEnd(row)
			if status, ok := protocol.Int(row["Exit_status"]); ok {
				diagnostic = map[string]any{"exit_status": status}
			}
		case state == "":
			state = "unknown"
		}
		output, errorFile := pbsPath(row["Output_Path"]), pbsPath(row["Error_Path"])
		workdir := ""
		if output != "" {
			workdir = path.Dir(output)
		}
		job := Job{
			NativeID: identity, Incarnation: stringField(row["ctime"]), State: state, Source: source, RawState: raw,
			ExitCode: code, FailureReason: reason, NativeDiagnostic: diagnostic,
			Workdir: strPtr(workdir), Name: strPtr(stringField(row["Job_Name"])),
			SubmittedAt: pbsTime(row["ctime"]), StartedAt: pbsTime(row["stime"]),
			Partition: strPtr(stringField(row["queue"])), Account: strPtr(stringField(row["Account_Name"])),
		}
		job.StdoutPath, job.StderrPath = outputPaths(output, errorFile)
		if Terminal(state) {
			job.EndedAt = pbsTime(row["obittime"])
		}
		if state == "queued" {
			job.StartedAt = nil
			job.EstimatedStartAt = pbsTime(mapAny(row["estimated"])["start_time"])
		}
		jobs[identity] = job
	}
	return jobs, nil
}

// pbsPath cuts the host off the name of an output file.
func pbsPath(value any) string {
	text := stringField(value)
	if _, name, ok := strings.Cut(text, ":"); ok {
		return name
	}
	return text
}

// pbsTime reads the text of ctime(3), or the seconds that other releases print.
func pbsTime(value any) *string {
	if stamp, err := time.Parse(time.ANSIC, stringField(value)); err == nil {
		return strPtr(stamp.Format(time.RFC3339))
	}
	return slurmTime(value)
}

func defaultInt(value any, fallback int) int {
	if number, ok := protocol.Int(value); ok {
		return number
	}
	return fallback
}
