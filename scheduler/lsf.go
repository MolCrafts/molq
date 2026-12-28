package scheduler

import (
	"context"
	"encoding/json"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/transport"
)

var lsfID = regexp.MustCompile(`Job <(\d+)>`)

var lsfDependencies = map[string]string{"after": "ended", "after_success": "done", "after_failure": "exit", "after_started": "started"}

// LSF maps one allocation onto bsub, bjobs and bkill.
type LSF struct{ core }

// NewLSF binds one LSF destination.
func NewLSF(target transport.Transport, cluster map[string]any) *LSF {
	return &LSF{core{transport: target, cluster: cluster, unclear: []string{"sending/receiving a message", "Communication time out"}}}
}

func (l *LSF) Validate(spec map[string]any) error {
	if err := l.validate(spec); err != nil {
		return err
	}
	resources, scheduling := mapAny(spec["resources"]), mapAny(spec["scheduling"])
	if err := layout(spec); err != nil {
		return err
	}
	if defaultInt(resources["nodes"], 1) != 1 || defaultInt(resources["cpus_per_task"], 1) != 1 {
		return unsupported("LSF mapping currently requires a single-node single-thread task layout")
	}
	if _, ok := resources["memory_bytes"]; ok || len(anySlice(resources["accelerators"])) > 0 {
		return unsupported("LSF memory/GPU/MPS allocation semantics require an explicit site mapping")
	}
	for _, key := range []string{"qos", "reservation"} {
		if _, ok := scheduling[key]; ok {
			return unsupported("No exact LSF mapping for these scheduling intents")
		}
	}
	return nil
}

func (l *LSF) Render(spec map[string]any, directory string) (string, error) {
	if err := l.Validate(spec); err != nil {
		return "", err
	}
	resources, scheduling := mapAny(spec["resources"]), mapAny(spec["scheduling"])
	directives := []string{
		"-cwd " + quote(directory), "-o " + quote(path.Join(directory, schedulerLog)), "-rn",
		"-n " + strconv.Itoa(defaultInt(resources["tasks"], 1)), `-R "span[hosts=1]"`,
	}
	if seconds, ok := protocol.Int(resources["time_limit_seconds"]); ok {
		minutes := (seconds + 59) / 60
		directives = append(directives, "-W "+strconv.Itoa(minutes/60)+":"+two(minutes%60))
	}
	for _, pair := range []struct{ field, flag string }{{"name", "J"}, {"partition", "q"}, {"account", "P"}} {
		if value, ok := scheduling[pair.field].(string); ok && value != "" {
			directives = append(directives, "-"+pair.flag+" "+value)
		}
	}
	if priority, _ := protocol.Int(scheduling["priority"]); priority > 0 {
		directives = append(directives, "-sp "+strconv.Itoa(priority))
	}
	if scheduling["exclusive"] == true {
		directives = append(directives, "-x")
	}
	if edges := anySlice(scheduling["dependencies"]); len(edges) > 0 {
		parts := make([]string, len(edges))
		for i, item := range edges {
			edge := mapAny(item)
			condition := lsfDependencies[stringField(edge["condition"])]
			parts[i] = condition + "(" + stringField(mapAny(edge["ref"])["native_id"]) + ")"
		}
		directives = append(directives, "-w "+quote(strings.Join(parts, " && ")))
	}
	body, err := RenderExecution(spec, l.launch)
	if err != nil {
		return "", err
	}
	return "#!/usr/bin/env bash\n" + prefix("#BSUB ", directives) + ownOutput(directory) + body, nil
}

func (l *LSF) Submit(ctx context.Context, spec map[string]any, directory string) (Job, error) {
	if err := l.prepareRun(ctx, directory, nil); err != nil {
		return Job{}, err
	}
	script, err := l.Render(spec, directory)
	if err != nil {
		return Job{}, err
	}
	var options []string
	if comment, ok := mapAny(spec["scheduling"])["comment"].(string); ok {
		options = append(options, "-Jd", comment)
	}
	text, err := l.submitScript(ctx, "bsub", `bsub "$@" < "$molq_script"`, script, options...)
	if err != nil {
		return Job{}, err
	}
	match := lsfID.FindStringSubmatch(text)
	if match == nil {
		return Job{}, protocol.FailOutcome("OUTCOME_UNKNOWN", "Unparseable accepted LSF identity", "unknown", nil)
	}
	return l.accepted(ctx, l.QueryMany, match[1])
}

const lsfColumns = "jobid stat submit_time start_time finish_time exec_cwd output_file error_file job_name job_description exit_code exit_reason queue proj_name"

func (l *LSF) QueryMany(ctx context.Context, ids []string, _ string) (map[string]Job, error) {
	return inChunks(ids, queryChunk, func(ids []string) (map[string]Job, error) {
		argv := guarded(append([]string{"env", "TZ=UTC", "bjobs", "-json", "-o", lsfColumns, "-a"}, ids...)...)
		result, err := l.run(ctx, argv, "bjobs", false, nil, false)
		if err != nil {
			return nil, err
		}
		jobs, unread, err := parseLSF(result.Text(), time.Now())
		if err != nil && result.ReturnCode == 0 {
			return nil, err
		}
		for _, id := range lacking(ids, jobs) {
			reason := unread[id]
			if reason == "" {
				reason = explained(string(result.Stderr), id)
			}
			if !strings.Contains(reason, "is not found") {
				failure := l.failed(result, "bjobs", false).(*protocol.Error)
				failure.Context["native_id"], failure.Context["detail"] = id, reason
				return jobs, failure
			}
		}
		return jobs, nil
	})
}

// own returns the IDs of this user's jobs, also of the ended ones that LSF
// remembers.
func (l *LSF) own(ctx context.Context, ended bool) ([]string, error) {
	argv := []string{"bjobs", "-noheader", "-o", "jobid"}
	if ended {
		argv = append(argv, "-a")
	}
	result, err := l.run(ctx, guarded(argv...), "bjobs", false, nil, false)
	if err != nil {
		return nil, err
	}
	if result.ReturnCode != 0 && !containsAny(string(result.Stderr), []string{"No unfinished job found", "No job found"}) {
		return nil, l.failed(result, "bjobs", false)
	}
	var ids []string
	for _, id := range strings.Fields(result.Text()) {
		if _, err := strconv.ParseUint(id, 10, 63); err == nil && !slices.Contains(ids, id) {
			ids = append(ids, id) // an array has one line per element
		}
	}
	return ids, nil
}

func (l *LSF) List(ctx context.Context, _ string) ([]Job, error) {
	ids, err := l.own(ctx, false)
	if err != nil {
		return nil, err
	}
	jobs, err := l.QueryMany(ctx, ids, "")
	return unfinished(jobs), err
}

func (l *LSF) History(ctx context.Context, ids []string) (map[string]Job, error) {
	return l.QueryMany(ctx, ids, "")
}

func (l *LSF) Cancel(ctx context.Context, job Job) (map[string]any, error) {
	return l.cancel(ctx, job, "bkill")
}

var lsfStates = map[string]string{
	"PEND": "queued", "WAIT": "queued", "PSUSP": "queued", "RUN": "running", "USUSP": "running", "SSUSP": "running",
	"DONE": "succeeded", "EXIT": "failed", "ZOMBI": "unknown", "UNKWN": "unknown",
}

// lsfReasons maps LSF's own reason for the end of a job in the state EXIT.
var lsfReasons = map[string]struct{ state, reason string }{
	"TERM_OWNER": {"cancelled", "cancelled"}, "TERM_ADMIN": {"cancelled", "cancelled"},
	"TERM_FORCE_OWNER": {"cancelled", "cancelled"}, "TERM_FORCE_ADMIN": {"cancelled", "cancelled"},
	"TERM_BUCKET_KILL": {"cancelled", "cancelled"}, "TERM_PREEMPT": {"cancelled", "preempted"},
	"TERM_RUNLIMIT": {"timed_out", "timeout"}, "TERM_CPULIMIT": {"timed_out", "timeout"}, "TERM_DEADLINE": {"timed_out", "deadline"},
	"TERM_MEMLIMIT": {"failed", "out_of_memory"}, "TERM_SWAP": {"failed", "out_of_memory"},
}

var lsfReason = regexp.MustCompile(`TERM_[A-Z_]+`)

// parseLSF returns the jobs, and what bjobs said about the ones it could not show.
func parseLSF(text string, now time.Time) (jobs map[string]Job, unread map[string]string, err error) {
	var data struct {
		Records []map[string]any `json:"RECORDS"`
	}
	jobs, unread = map[string]Job{}, map[string]string{}
	if err := json.Unmarshal([]byte(text), &data); err != nil {
		return jobs, unread, protocol.Fail("SCHEDULER_UNAVAILABLE", "Invalid/partial LSF query response", nil)
	}
	past := func(value any) *string { return lsfTime(stringField(value), now, now.Add(24*time.Hour)) }
	for _, row := range data.Records {
		identity := stringField(row["JOBID"])
		if row["ERROR"] != nil {
			unread[identity] = stringField(row["ERROR"])
			continue
		}
		raw := stringField(row["STAT"])
		state, reason := lsfStates[raw], ""
		if state == "" {
			state = "unknown"
		}
		var diagnostic map[string]any
		if state == "failed" {
			reason = "failed"
			if known, ok := lsfReasons[lsfReason.FindString(stringField(row["EXIT_REASON"]))]; ok {
				state, reason = known.state, known.reason
			}
			if text := blankNil(stringField(row["EXIT_REASON"])); text != nil {
				diagnostic = map[string]any{"exit_reason": *text}
			}
		}
		var code *int
		if text, ok := row["EXIT_CODE"].(string); ok {
			if number, err := strconv.Atoi(text); err == nil {
				code = &number
			}
		} else if number, ok := protocol.Int(row["EXIT_CODE"]); ok {
			code = &number
		}
		output := stringField(row["OUTPUT_FILE"])
		workdir := stringField(row["EXEC_CWD"])
		if workdir == "" || workdir == "-" {
			workdir = ""
			if strings.HasPrefix(output, "/") {
				workdir = path.Dir(output)
			}
		}
		submitted := stringField(row["SUBMIT_TIME"])
		incarnation := submitted
		if submitted != "" && output != "" && output != "-" {
			incarnation = submitted + "|" + output
		}
		job := Job{
			NativeID: identity, Incarnation: incarnation, State: state, Source: "accounting", RawState: raw,
			ExitCode: code, FailureReason: reason, NativeDiagnostic: diagnostic,
			Workdir: strPtr(workdir), Name: strPtr(stringField(row["JOB_NAME"])),
			Comment:     blankNil(stringField(row["JOB_DESCRIPTION"])),
			SubmittedAt: past(submitted),
			Partition:   blankNil(stringField(row["QUEUE"])), Account: blankNil(stringField(row["PROJ_NAME"])),
		}
		job.StdoutPath, job.StderrPath = outputPaths(output, stringField(row["ERROR_FILE"]))
		// For a waiting job, and for the end of a running one, LSF shows a forecast.
		if state == "queued" {
			job.EstimatedStartAt = lsfTime(stringField(row["START_TIME"]), now, now.AddDate(1, 0, 0))
		} else {
			job.StartedAt = past(row["START_TIME"])
		}
		if Terminal(state) {
			job.EndedAt = past(row["FINISH_TIME"])
		}
		jobs[identity] = job
	}
	return jobs, unread, nil
}

// lsfTime reads "Oct  7 10:00", with a year where LSF shows one and a letter
// that marks a forecast. Without a year it means the one closest to now that is
// not after the limit.
func lsfTime(text string, now, limit time.Time) *string {
	words := strings.Fields(text)
	if len(words) > 3 && len(words[len(words)-1]) == 1 {
		words = words[:len(words)-1]
	}
	text = strings.Join(words, " ")
	for _, layout := range []string{"Jan 2 15:04 2006", "Jan 2 15:04:05 2006"} {
		if stamp, err := time.Parse(layout, text); err == nil {
			return strPtr(stamp.Format(time.RFC3339))
		}
	}
	var closest time.Time
	for year := now.UTC().Year() - 1; year <= now.UTC().Year()+1; year++ {
		stamp, err := time.Parse("Jan 2 15:04 2006", text+" "+strconv.Itoa(year))
		if err == nil && !stamp.After(limit) && (closest.IsZero() || stamp.Sub(now).Abs() < closest.Sub(now).Abs()) {
			closest = stamp
		}
	}
	if closest.IsZero() {
		return nil
	}
	return strPtr(closest.Format(time.RFC3339))
}

func blankNil(value string) *string {
	if value == "" || value == "-" {
		return nil
	}
	return &value
}
