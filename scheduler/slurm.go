package scheduler

import (
	"context"
	"encoding/json"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/transport"
)

var slurmStates = map[string]string{
	"PENDING": "queued", "CONFIGURING": "queued", "RUNNING": "running", "COMPLETING": "running",
	"SUSPENDED": "running", "COMPLETED": "succeeded", "FAILED": "failed", "NODE_FAIL": "failed",
	"OUT_OF_MEMORY": "failed", "BOOT_FAIL": "failed", "CANCELLED": "cancelled", "PREEMPTED": "cancelled",
	"TIMEOUT": "timed_out", "DEADLINE": "timed_out",
}

var slurmDependencies = map[string]string{"after": "afterany", "after_success": "afterok", "after_failure": "afternotok", "after_started": "after"}

// Slurm maps one allocation onto sbatch, squeue, sacct and scancel.
type Slurm struct{ core }

// NewSlurm binds one Slurm destination.
func NewSlurm(target transport.Transport, cluster map[string]any) *Slurm {
	return &Slurm{core{transport: target, cluster: cluster}}
}

func (s *Slurm) launch(unit map[string]any, payload string) (string, error) {
	intent := mapAny(unit["launch"])
	if len(intent) == 0 {
		intent = map[string]any{"kind": "direct"}
	}
	placement := mapAny(unit["placement"])
	if intent["kind"] == "mpi" && s.cluster["launcher"] == "srun" {
		ranks, _ := protocol.Int(intent["ranks"])
		threads, ok := protocol.Int(intent["threads"])
		if !ok {
			threads = 1
		}
		return "srun --exclusive --ntasks=" + strconv.Itoa(ranks) + " --cpus-per-task=" + strconv.Itoa(threads) + " " + payload, nil
	}
	if intent["kind"] == "direct" && len(placement) > 0 {
		tasks, ok := protocol.Int(placement["tasks"])
		if !ok {
			tasks = 1
		}
		if tasks != 1 {
			return "", unsupported("Direct placement is exactly one task; use MPI for multiple ranks")
		}
		cpus, ok := protocol.Int(placement["cpus_per_task"])
		if !ok {
			cpus = 1
		}
		return "srun --exclusive --ntasks=1 --cpus-per-task=" + strconv.Itoa(cpus) + " " + payload, nil
	}
	return s.core.launch(unit, payload)
}

func (s *Slurm) Validate(spec map[string]any) error {
	if _, err := arrayIndices(spec); err != nil {
		return err
	}
	if err := s.validateUnits(spec); err != nil {
		return err
	}
	resources := mapAny(spec["resources"])
	if _, err := memoryMiB(resources); err != nil {
		return err
	}
	nodes, ok := protocol.Int(resources["nodes"])
	if !ok {
		if mapAny(spec["execution"])["watchdog"] != nil {
			// Without --nodes Slurm may spread tasks over several nodes, and
			// the watchdog samples only the batch node.
			return unsupported("A Slurm GPU watchdog requires resources.nodes 1")
		}
		nodes = 1
	}
	units, _ := mapAny(spec["execution"])["units"].([]any)
	if slurmParallel(mapAny(mapAny(spec["execution"])["plan"])) {
		if nodes != 1 || len(anySlice(resources["accelerators"])) != 0 {
			return unsupported("Parallel Slurm steps require one node and CPU-only resources")
		}
		if _, err := slurmStepMemory(resources); err != nil {
			return err
		}
		for _, item := range units {
			if mapAny(mapAny(item)["launch"])["kind"] == "mpi" && s.cluster["launcher"] != "srun" {
				return unsupported("Parallel Slurm MPI steps require the srun launcher")
			}
		}
	}
	if nodes > 1 && len(units) > 1 {
		for _, item := range units {
			unit := mapAny(item)
			launch := mapAny(unit["launch"])
			kind, _ := launch["kind"].(string)
			if kind == "" {
				kind = "direct"
			}
			if kind == "direct" && len(mapAny(unit["placement"])) == 0 {
				return unsupported("Multi-node direct units require explicit native-step placement")
			}
		}
	}
	tasks, hasTasks := protocol.Int(resources["tasks"])
	if !hasTasks {
		tasks = 1
	}
	if len(units) > 1 && !hasTasks {
		return protocol.Fail("RESOURCE_REQUEST_INVALID", "Multi-unit batch execution requires an explicit task budget", nil)
	}
	cpus, hasCPUs := protocol.Int(resources["cpus_per_task"])
	if !hasCPUs {
		cpus = 1
	}
	for _, item := range units {
		launch := mapAny(mapAny(item)["launch"])
		ranks, ok := protocol.Int(launch["ranks"])
		if !ok {
			ranks = 1
		}
		threads, ok := protocol.Int(launch["threads"])
		if !ok {
			threads = 1
		}
		placement := mapAny(mapAny(item)["placement"])
		if placed, ok := protocol.Int(placement["cpus_per_task"]); ok && placed > cpus {
			return protocol.Fail("EXECUTION_RESOURCE_CONFLICT", "Placement exceeds CPUs per allocation task", nil)
		}
		if ranks > tasks || threads > cpus {
			return protocol.Fail("EXECUTION_RESOURCE_CONFLICT", "MPI launch exceeds the allocation layout", nil)
		}
	}
	accelerators, _ := resources["accelerators"].([]any)
	if len(accelerators) > 1 {
		return unsupported("Multiple accelerator requests require an unambiguous native resource mapping")
	}
	if len(accelerators) == 1 {
		acc := mapAny(accelerators[0])
		if acc["kind"] == "nvidia_mps" && acc["scope"] != "per_node" {
			return unsupported("Slurm MPS is represented per node")
		}
	}
	for _, item := range anySlice(mapAny(spec["scheduling"])["dependencies"]) {
		edge := mapAny(item)
		if _, ok := slurmDependencies[stringField(edge["condition"])]; !ok {
			return unsupported("This dependency condition has no exact Slurm mapping")
		}
	}
	return nil
}

func (s *Slurm) validateUnits(spec map[string]any) error {
	units, _ := mapAny(spec["execution"])["units"].([]any)
	for _, item := range units {
		if _, err := s.launch(mapAny(item), "true"); err != nil {
			return err
		}
	}
	return nil
}

func (s *Slurm) Render(spec map[string]any, directory string) (string, error) {
	options := slurmLocationOptions(directory, mapAny(spec["scheduling"])["array"] != nil)
	for i, option := range options {
		flag, value, _ := strings.Cut(option, "=")
		options[i] = flag + "=" + quote(value)
	}
	return s.render(spec, options)
}

func slurmLocationOptions(directory string, array bool) []string {
	// Slurm expands percent sequences in output and error filenames.
	logs := strings.ReplaceAll(directory, "%", "%%")
	if array {
		logs += "/%a"
	}
	return []string{"--chdir=" + directory, "--output=" + logs + "/stdout", "--error=" + logs + "/stderr"}
}

func (s *Slurm) render(spec map[string]any, directives []string) (string, error) {
	if err := s.Validate(spec); err != nil {
		return "", err
	}
	resources, scheduling := mapAny(spec["resources"]), mapAny(spec["scheduling"])
	for _, pair := range []struct{ field, flag string }{{"nodes", "nodes"}, {"tasks", "ntasks"}, {"cpus_per_task", "cpus-per-task"}} {
		if value, ok := protocol.Int(resources[pair.field]); ok {
			directives = append(directives, "--"+pair.flag+"="+strconv.Itoa(value))
		}
	}
	if memory, err := memoryMiB(resources); err != nil {
		return "", err
	} else if memory != "" {
		directives = append(directives, "--mem="+memory+"M")
	}
	if seconds, ok := protocol.Int(resources["time_limit_seconds"]); ok {
		directives = append(directives, "--time="+strconv.Itoa(seconds/3600)+":"+two(seconds%3600/60)+":"+two(seconds%60))
	}
	name := stringField(scheduling["name"])
	if name == "" {
		// Preserve the name Slurm used to derive from the staged script.
		name = "job.sh"
	}
	directives = append(directives, "--job-name="+name)
	if scheduling["requeue"] == true {
		directives = append(directives, "--requeue")
	} else {
		directives = append(directives, "--no-requeue")
	}
	for _, pair := range []struct{ field, flag string }{{"partition", "partition"}, {"account", "account"}, {"qos", "qos"}, {"reservation", "reservation"}} {
		if value, ok := scheduling[pair.field].(string); ok && value != "" {
			directives = append(directives, "--"+pair.flag+"="+value)
		}
	}
	if priority, ok := protocol.Int(scheduling["priority"]); ok {
		directives = append(directives, "--priority="+strconv.Itoa(priority))
	}
	if scheduling["exclusive"] == true {
		directives = append(directives, "--exclusive")
	}
	for _, item := range anySlice(resources["accelerators"]) {
		acc := mapAny(item)
		quantity, _ := protocol.Int(acc["quantity"])
		if acc["kind"] == "nvidia_mps" {
			directives = append(directives, "--gres=mps:"+strconv.Itoa(quantity))
			continue
		}
		resource := strconv.Itoa(quantity)
		if model, ok := acc["model"].(string); ok && model != "" {
			resource = model + ":" + resource
		}
		flag := "gpus"
		if acc["scope"] == "per_node" {
			flag = "gpus-per-node"
		}
		directives = append(directives, "--"+flag+"="+resource)
	}
	if edges := anySlice(scheduling["dependencies"]); len(edges) > 0 {
		parts := make([]string, 0, len(edges))
		for _, item := range edges {
			edge := mapAny(item)
			ref := mapAny(edge["ref"])
			parts = append(parts, slurmDependencies[stringField(edge["condition"])]+":"+stringField(ref["native_id"]))
		}
		directives = append(directives, "--dependency="+strings.Join(parts, ","))
	}
	launch := s.launch
	if slurmParallel(mapAny(mapAny(spec["execution"])["plan"])) {
		memory, _ := slurmStepMemory(resources)
		launch = func(unit map[string]any, payload string) (string, error) {
			return s.launchIsolated(unit, payload, memory)
		}
	}
	body, err := RenderExecution(spec, launch)
	if err != nil {
		return "", err
	}
	if indices, _ := arrayIndices(spec); len(indices) > 0 {
		directives = append(directives, "--array="+arrayOption(spec, indices))
		body = "cd -- \"${SLURM_ARRAY_TASK_ID:?missing array index}\" || exit 126\n" + body
	}
	return "#!/usr/bin/env bash\n" + prefix("#SBATCH ", directives) + body, nil
}

func (s *Slurm) Submit(ctx context.Context, spec map[string]any, directory string) (Job, error) {
	script, err := s.render(spec, nil)
	if err != nil {
		return Job{}, err
	}
	indices, _ := arrayIndices(spec)
	if err := s.prepareRun(ctx, directory, indices); err != nil {
		return Job{}, err
	}
	// CLI options take precedence over inherited SBATCH_* settings.
	argv := append([]string{"sbatch", "--parsable"}, slurmLocationOptions(directory, len(indices) != 0)...)
	name := stringField(mapAny(spec["scheduling"])["name"])
	if name == "" {
		name = "job.sh"
	}
	requeueFlag := "--no-requeue"
	if mapAny(spec["scheduling"])["requeue"] == true {
		requeueFlag = "--requeue"
	}
	argv = append(argv, "--job-name="+name, requeueFlag)
	if len(indices) != 0 {
		argv = append(argv, "--array="+arrayOption(spec, indices))
	}
	if comment, ok := mapAny(spec["scheduling"])["comment"].(string); ok {
		argv = append(argv, "--comment", comment)
	}
	text, err := s.nativeWithLabel(ctx, append([]string{"env", "-u", "SBATCH_ARRAY_INX"}, argv...), "sbatch", true, []byte(script), true)
	if err != nil {
		return Job{}, err
	}
	identity := strings.Split(strings.TrimSpace(text), ";")[0]
	if identity == "" || strings.IndexFunc(identity, func(r rune) bool { return r < '0' || r > '9' }) >= 0 {
		return Job{}, protocol.FailOutcome("OUTCOME_UNKNOWN", "Cannot parse accepted allocation identity", "unknown", nil)
	}
	if len(indices) != 0 {
		return s.acceptedArray(ctx, identity, indices)
	}
	return s.accepted(ctx, s.QueryMany, identity)
}

func (s *Slurm) QueryMany(ctx context.Context, ids []string, _ string) (map[string]Job, error) {
	if len(ids) == 0 {
		return map[string]Job{}, nil
	}
	text, err := s.native(ctx, []string{"squeue", "--array", "--json", "--jobs", strings.Join(ids, ",")}, false, nil, false)
	if err != nil {
		item, ok := err.(*protocol.Error)
		if !ok {
			return nil, err
		}
		stderr, _ := item.Context["stderr"].(string)
		code, _ := protocol.Int(item.Context["returncode"])
		if code != 1 || !strings.Contains(stderr, "Invalid job id specified") {
			return nil, err
		}
		return s.History(ctx, ids)
	}
	jobs, err := s.parse(text, "queue")
	if err != nil {
		return nil, err
	}
	var missing []string
	for _, id := range ids {
		if _, ok := jobs[id]; !ok {
			missing = append(missing, id)
		}
	}
	if len(missing) > 0 {
		history, err := s.History(ctx, missing)
		if err != nil {
			return nil, err
		}
		for id, job := range history {
			jobs[id] = job
		}
	}
	out := map[string]Job{}
	for _, id := range ids {
		if job, ok := jobs[id]; ok {
			out[id] = job
		}
	}
	return out, nil
}

func (s *Slurm) List(ctx context.Context, _ string) ([]Job, error) {
	text, err := s.native(ctx, []string{"squeue", "--me", "--array", "--json"}, false, nil, false)
	if err != nil {
		return nil, err
	}
	jobs, err := s.parse(text, "queue")
	if err != nil {
		return nil, err
	}
	out := make([]Job, 0, len(jobs))
	for _, job := range jobs {
		out = append(out, job)
	}
	return out, nil
}

func (s *Slurm) History(ctx context.Context, ids []string) (map[string]Job, error) {
	if len(ids) == 0 {
		return map[string]Job{}, nil
	}
	text, err := s.native(ctx, []string{"sacct", "--json", "--duplicates", "--jobs", strings.Join(ids, ",")}, false, nil, false)
	if err != nil {
		return nil, err
	}
	return s.parse(text, "accounting")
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
	return parseSlurmJobs(text, "accounting")
}

func (s *Slurm) Cancel(ctx context.Context, job Job) (map[string]any, error) {
	if Terminal(job.State) {
		return map[string]any{"outcome": "already_terminal"}, nil
	}
	_, err := s.native(ctx, []string{"scancel", job.NativeID}, true, nil, false)
	if err != nil {
		if item, ok := err.(*protocol.Error); ok && item.Kind == "SUBMISSION_REJECTED" {
			return nil, protocol.Fail("CANCEL_REJECTED", "Native cancellation rejected", item.Context)
		}
		return nil, err
	}
	return map[string]any{"outcome": "accepted"}, nil
}

func (s *Slurm) Requeue(ctx context.Context, job Job) error {
	if job.Source != "queue" || (job.RawState != "RUNNING" && job.RawState != "CONFIGURING" && job.RawState != "STOPPED" && job.RawState != "SUSPENDED") {
		return protocol.Fail("REQUEUE_REJECTED", "Requeue requires an incomplete Slurm job in the live queue", nil)
	}
	_, err := s.native(ctx, []string{"scontrol", "requeue", "Incomplete", job.NativeID}, true, nil, false)
	if failure, ok := err.(*protocol.Error); ok && failure.Kind == "SUBMISSION_REJECTED" {
		return protocol.Fail("REQUEUE_REJECTED", "Native requeue rejected", failure.Context)
	}
	return err
}

func (s *Slurm) parse(text, source string) (map[string]Job, error) {
	jobs, err := parseSlurmJobs(text, source)
	if err != nil {
		return nil, err
	}
	out := map[string]Job{}
	for _, job := range jobs {
		if previous, ok := out[job.NativeID]; ok && previous.Incarnation != job.Incarnation {
			project := ""
			if job.Workdir != nil {
				project, _ = RunLocation(*job.Workdir)
			}
			if source == "accounting" && previous.Workdir != nil && job.Workdir != nil &&
				*previous.Workdir == *job.Workdir && project != "" {
				old, oldOK := protocol.Int(previous.NativeDiagnostic["restart_cnt"])
				next, nextOK := protocol.Int(job.NativeDiagnostic["restart_cnt"])
				if oldOK && nextOK {
					if next > old && job.Incarnation > previous.Incarnation {
						out[job.NativeID] = job
						continue
					}
					if next < old && job.Incarnation < previous.Incarnation {
						continue
					}
				}
			}
			return nil, protocol.Fail("JOB_IDENTITY_UNVERIFIABLE", "Multiple incarnations match native ID; use historical range query", nil)
		}
		out[job.NativeID] = job
	}
	return out, nil
}

func parseSlurmJobs(text, source string) ([]Job, error) {
	var data struct {
		Errors   any              `json:"errors"`
		Warnings any              `json:"warnings"`
		Jobs     []map[string]any `json:"jobs"`
	}
	if err := json.Unmarshal([]byte(text), &data); err != nil || data.Jobs == nil || nonempty(data.Errors) || slurmWarningsPartial(data.Warnings, source, len(data.Jobs)) {
		return nil, protocol.Fail("SCHEDULER_UNAVAILABLE", "Invalid/partial Slurm JSON response", nil)
	}
	jobs := make([]Job, 0, len(data.Jobs))
	for _, row := range data.Jobs {
		rows, err := expandSlurmArrayRow(row, source)
		if err != nil {
			return nil, err
		}
		for _, member := range rows {
			job, err := slurmJob(member, source)
			if err != nil {
				return nil, protocol.Fail("SCHEDULER_UNAVAILABLE", "Invalid/partial Slurm JSON response", nil)
			}
			jobs = append(jobs, job)
		}
	}
	return jobs, nil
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

func slurmJob(row map[string]any, source string) (Job, error) {
	identity := stringField(row["job_id"])
	if identity == "" || strings.IndexFunc(identity, func(r rune) bool { return r < '0' || r > '9' }) >= 0 {
		return Job{}, protocol.Fail("SCHEDULER_UNAVAILABLE", "Invalid/partial Slurm JSON response", nil)
	}
	identity, arrayIndex, err := slurmIdentity(row, source, identity)
	if err != nil {
		return Job{}, err
	}
	var states any
	if source == "queue" {
		states = row["job_state"]
	} else {
		states = mapAny(row["state"])["current"]
	}
	raw := firstString(states)
	if strings.TrimSpace(raw) == "" {
		return Job{}, protocol.Fail("SCHEDULER_UNAVAILABLE", "Invalid/partial Slurm JSON response", nil)
	}
	if flags, ok := states.([]any); ok {
		parts := make([]string, 0, len(flags))
		for _, flag := range flags {
			if text, ok := flag.(string); ok && strings.TrimSpace(text) != "" {
				parts = append(parts, text)
			} else {
				return Job{}, protocol.Fail("SCHEDULER_UNAVAILABLE", "Invalid Slurm state flags", nil)
			}
		}
		raw = strings.Join(parts, ",")
	}
	token := strings.TrimRight(strings.Fields(firstString(states))[0], "+")
	state := slurmStates[token]
	if state == "" {
		state = "unknown"
	}
	// A base terminal state with any outstanding flag is not safe to collect.
	if Terminal(state) && (strings.Contains(raw, ",") || strings.HasSuffix(strings.Fields(raw)[0], "+")) {
		state = "unknown"
	}
	times := mapAny(row["time"])
	var submitted, started, ended *string
	if source == "queue" {
		submitted = slurmTime(row["submit_time"])
		started = slurmTime(row["start_time"])
		ended = slurmTime(row["end_time"])
	} else {
		submitted = slurmTime(times["submission"])
		started = slurmTime(times["start"])
		ended = slurmTime(times["end"])
	}
	var estimated *string
	if token == "PENDING" {
		// squeue reports its start forecast in start_time for pending jobs.
		estimated, started = started, nil
	}
	exitCode := slurmExitCode(row)
	if !Terminal(state) {
		ended = nil
		exitCode = nil
	}
	incarnation := ""
	if submitted != nil {
		incarnation = *submitted
	}
	workdir := stringField(row["working_directory"])
	if source == "queue" {
		workdir = stringField(row["current_working_directory"])
	}
	if arrayIndex != "" && workdir != "" {
		workdir = path.Join(workdir, arrayIndex)
	}
	stdout := stringField(row["standard_output"])
	stderr := stringField(row["standard_error"])
	if arrayIndex != "" && workdir != "" {
		stdout = strings.ReplaceAll(stdout, "%a", arrayIndex)
		stderr = strings.ReplaceAll(stderr, "%a", arrayIndex)
	}
	comment := row["comment"]
	if object, ok := comment.(map[string]any); ok {
		comment = object["job"]
	}
	var commentPtr *string
	if text, ok := comment.(string); ok {
		commentPtr = &text
	} else if comment != nil {
		return Job{}, protocol.Fail("SCHEDULER_UNAVAILABLE", "Invalid/partial Slurm JSON response", nil)
	}
	return Job{
		NativeID: identity, Incarnation: incarnation, State: state, Source: source, RawState: raw,
		ExitCode: exitCode, Workdir: strPtr(workdir), Name: strPtr(stringField(row["name"])),
		StdoutPath: strPtr(stdout), StderrPath: strPtr(stderr),
		FailureReason: slurmFailureReason(token, row), NativeDiagnostic: slurmDiagnostic(row, source),
		Comment: commentPtr, SubmittedAt: submitted, StartedAt: started, EndedAt: ended,
		EstimatedStartAt: estimated, Partition: strPtr(stringField(row["partition"])),
		Account: strPtr(stringField(row["account"])), QOS: strPtr(stringField(row["qos"])),
	}, nil
}

func slurmExitCode(row map[string]any) *int {
	exitCode, ok := row["exit_code"].(map[string]any)
	if !ok {
		return nil
	}
	status := slurmNumber(exitCode["return_code"])
	signal := exitCode["signal"]
	var signalID *int
	if object, ok := signal.(map[string]any); ok {
		signalID = slurmNumber(object["id"])
	} else {
		signalID = slurmNumber(signal)
	}
	if status != nil && *status != 0 {
		return status
	}
	if signalID != nil && *signalID != 0 {
		code := 128 + *signalID
		return &code
	}
	return status
}

func slurmNumber(value any) *int {
	if object, ok := value.(map[string]any); ok {
		if object["set"] == false || object["infinite"] == true {
			return nil
		}
		value = object["number"]
	}
	number, ok := protocol.Int(value)
	if !ok {
		return nil
	}
	return &number
}

func slurmTime(value any) *string {
	number := slurmNumber(value)
	if number == nil || *number <= 0 {
		return nil
	}
	text := time.Unix(int64(*number), 0).UTC().Format(time.RFC3339)
	return &text
}

func prefix(flag string, lines []string) string {
	var out strings.Builder
	for _, line := range lines {
		out.WriteString(flag)
		out.WriteString(line)
		out.WriteByte('\n')
	}
	return out.String()
}

func two(value int) string {
	if value < 10 {
		return "0" + strconv.Itoa(value)
	}
	return strconv.Itoa(value)
}

func firstString(value any) string {
	switch item := value.(type) {
	case string:
		return item
	case []any:
		if len(item) == 0 {
			return ""
		}
		return stringField(item[0])
	default:
		return stringField(value)
	}
}

func anySlice(value any) []any {
	items, _ := value.([]any)
	return items
}

func stringField(value any) string {
	switch item := value.(type) {
	case string:
		return item
	case json.Number:
		return item.String()
	case float64:
		return strconv.Itoa(int(item))
	case int:
		return strconv.Itoa(item)
	case int64:
		return strconv.Itoa(int(item))
	default:
		return ""
	}
}

func joinStrings(argv []string) string {
	parts := make([]string, len(argv))
	for i, arg := range argv {
		parts[i] = quote(arg)
	}
	return strings.Join(parts, " ")
}
