package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/transport"
)

// External forwards every Scheduler call to one long-lived child process over
// JSON-RPC 2.0 on stdio. It holds no platform logic and no job state: the
// child owns platform I/O, and the platform remains the job truth.
type External struct {
	core
	name        string
	command     []string
	timeout     time.Duration
	config      map[string]any
	slots       chan struct{}
	log         io.Writer
	mu          sync.Mutex
	process     *pluginProcess
	stopTimeout time.Duration
	// closed is set by Close. A replaced binding may still be held by a
	// handler mid-request; it must not start a child nobody will stop.
	closed bool
}

// NewExternal binds a cluster whose Scheduler is an external process.
func NewExternal(cluster map[string]any) (*External, error) {
	binding := mapAny(cluster["external"])
	var command []string
	for _, word := range anySlice(binding["command"]) {
		text, ok := word.(string)
		if !ok || text == "" {
			command = nil
			break
		}
		command = append(command, text)
	}
	name, _ := binding["name"].(string)
	if len(command) == 0 || name == "" {
		return nil, protocol.Fail("INVALID_INPUT", "External Scheduler requires external.command and external.name", nil)
	}
	timeout := defaultInt(binding["timeout_seconds"], 60)
	concurrency := defaultInt(binding["max_concurrency"], 4)
	config := mapAny(binding["config"])
	return &External{
		core:        core{transport: transport.None{}, cluster: cluster},
		name:        name,
		command:     command,
		timeout:     time.Duration(timeout) * time.Second,
		config:      config,
		slots:       make(chan struct{}, max(concurrency, 1)),
		log:         os.Stderr,
		stopTimeout: 5 * time.Second,
	}, nil
}

// mutations are calls whose dispatch may have changed platform state.
var mutations = map[string]bool{"scheduler.submit": true, "scheduler.cancel": true, "scheduler.requeue": true}

func (e *External) failure(kind, message string, extra map[string]any) error {
	context := map[string]any{"scheduler": e.name}
	for key, value := range extra {
		context[key] = value
	}
	return protocol.Fail(kind, message, context)
}

func (e *External) unknown(method, message string, extra map[string]any) error {
	context := map[string]any{"scheduler": e.name, "method": method}
	for key, value := range extra {
		context[key] = value
	}
	return protocol.FailOutcome("OUTCOME_UNKNOWN", message, "unknown", context)
}

// running returns a live, handshaken child, starting one when needed.
func (e *External) running(ctx context.Context) (*pluginProcess, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return nil, e.failure("SCHEDULER_UNAVAILABLE", "External Scheduler binding was replaced or closed", map[string]any{"dispatched": false})
	}
	if e.process != nil && e.process.alive() {
		return e.process, nil
	}
	e.process = nil
	process, err := startPlugin(e.command, e.log, "molq scheduler "+e.name+": ")
	if err != nil {
		return nil, e.failure("SCHEDULER_UNAVAILABLE", "Cannot start external Scheduler", map[string]any{
			"command": e.command[0], "detail": err.Error(),
		})
	}
	contract := protocol.Current()
	params := map[string]any{"molq_version": contract.Release(), "contract_sha256": contract.SHA256(), "config": e.config}
	var hello struct {
		Name     string `json:"name"`
		Version  string `json:"molq_version"`
		Contract string `json:"contract_sha256"`
	}
	if err := e.exchange(ctx, process, "scheduler.hello", params, &hello); err != nil {
		process.abandon("handshake failed")
		return nil, err
	}
	if hello.Contract != contract.SHA256() {
		process.abandon("handshake failed")
		return nil, e.failure("SCHEDULER_CONTRACT_MISMATCH", "External Scheduler was built against a different molq contract", map[string]any{
			"expected_contract_sha256": contract.SHA256(), "actual_contract_sha256": hello.Contract,
			"expected_molq_version": contract.Release(), "actual_molq_version": hello.Version,
		})
	}
	if hello.Name != e.name {
		process.abandon("handshake failed")
		return nil, e.failure("SCHEDULER_UNAVAILABLE", "External Scheduler name differs from the cluster binding", map[string]any{
			"expected_name": e.name, "actual_name": hello.Name,
		})
	}
	e.process = process
	return process, nil
}

// call runs one bounded protocol call and decodes the validated result.
func (e *External) call(ctx context.Context, method string, params map[string]any, out any) error {
	ctx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()
	select {
	case e.slots <- struct{}{}:
	case <-ctx.Done():
		return e.failure("SCHEDULER_TIMEOUT", "External Scheduler is busy", map[string]any{"method": method, "dispatched": false})
	}
	defer func() { <-e.slots }()
	process, err := e.running(ctx)
	if err != nil {
		return err
	}
	return e.exchange(ctx, process, method, params, out)
}

func (e *External) exchange(ctx context.Context, process *pluginProcess, method string, params map[string]any, out any) error {
	wire, err := jsonValue(params)
	if err != nil {
		return err
	}
	if err := protocol.Current().ValidatePlugin(method, "params", wire); err != nil {
		return err
	}
	mutation := mutations[method]
	frames := process.frames.Load()
	reply, err := process.request(ctx.Done(), method, wire)
	switch {
	case err == nil:
	case errors.Is(err, errFrameTooLarge):
		return e.failure("INVALID_INPUT", "External Scheduler request exceeds the 1 MiB frame limit", map[string]any{"method": method})
	case errors.Is(err, errPluginNotSent):
		return e.failure("SCHEDULER_UNAVAILABLE", "External Scheduler process is not accepting requests", map[string]any{"method": method, "dispatched": false})
	case errors.Is(err, errPluginTimeout):
		e.stopIfSilent(process, frames)
		if mutation {
			return e.unknown(method, "External Scheduler mutation timed out; reconcile before retrying", map[string]any{"timeout_seconds": int(e.timeout / time.Second)})
		}
		return e.failure("SCHEDULER_TIMEOUT", "External Scheduler call timed out", map[string]any{"method": method, "timeout_seconds": int(e.timeout / time.Second)})
	default:
		reason := process.reason
		if mutation {
			return e.unknown(method, "External Scheduler exited during a mutation", map[string]any{"detail": reason})
		}
		return e.failure("SCHEDULER_UNAVAILABLE", "External Scheduler exited during the call", map[string]any{"method": method, "detail": reason})
	}
	if reply.err != nil {
		return e.remoteError(method, mutation, reply.err)
	}
	var result any
	if err := json.Unmarshal(reply.result, &result); err == nil {
		err = protocol.Current().ValidatePlugin(method, "result", result)
		if err == nil {
			err = json.Unmarshal(reply.result, out)
		}
		if err == nil {
			return nil
		}
		reason := err.Error()
		if item, ok := err.(*protocol.Error); ok {
			reason = stringOf(item.Context["reason"])
		}
		if mutation {
			return e.unknown(method, "External Scheduler returned an invalid mutation result", map[string]any{"reason": reason})
		}
		return e.failure("SCHEDULER_UNAVAILABLE", "External Scheduler returned an invalid result", map[string]any{"method": method, "reason": reason})
	}
	if mutation {
		return e.unknown(method, "External Scheduler returned an undecodable mutation result", nil)
	}
	return e.failure("SCHEDULER_UNAVAILABLE", "External Scheduler returned an undecodable result", map[string]any{"method": method})
}

// stopIfSilent stops a child that sent no frame at all while a call waited
// out its whole timeout, so the next call starts a fresh one. A crash already
// restarts on the next call; a wedged child never reaches EOF and would
// otherwise time out every call forever. A slow child that still answers
// other calls is kept. Calls still waiting on the stopped child fail as
// exited (mutations: OUTCOME_UNKNOWN); accepted platform jobs are untouched.
func (e *External) stopIfSilent(process *pluginProcess, frames uint64) {
	if !process.alive() || process.heardSince(frames) {
		return
	}
	_, _ = io.WriteString(e.log, "molq scheduler "+e.name+": stopped unresponsive process\n")
	process.abandon("stopped after sending nothing for a whole call timeout")
}

// remoteError passes a structured plugin error through unchanged when its
// kind is one the plugin contract allows (scheduler_plugin.error_kinds).
func (e *External) remoteError(method string, mutation bool, item *pluginError) error {
	var data struct {
		Kind    string         `json:"kind"`
		Message string         `json:"message"`
		Outcome string         `json:"outcome"`
		Context map[string]any `json:"context"`
	}
	if json.Unmarshal(item.Data, &data) != nil || data.Kind == "" {
		extra := map[string]any{"method": method, "code": item.Code, "detail": item.Message}
		if mutation {
			return e.unknown(method, "External Scheduler mutation failed without structured evidence", extra)
		}
		return e.failure("SCHEDULER_UNAVAILABLE", "External Scheduler failed without structured error data", extra)
	}
	if data.Message == "" {
		data.Message = item.Message
	}
	if !protocol.Current().PluginErrorKind(data.Kind) {
		// A kind outside the plugin contract has no stable meaning or exit
		// code for clients; keep it as evidence only.
		extra := map[string]any{}
		for key, value := range data.Context {
			extra[key] = value
		}
		extra["method"], extra["plugin_kind"], extra["detail"] = method, data.Kind, data.Message
		if mutation {
			return e.unknown(method, "External Scheduler mutation failed with an error kind outside the contract", extra)
		}
		return e.failure("SCHEDULER_UNAVAILABLE", "External Scheduler failed with an error kind outside the contract", extra)
	}
	switch data.Outcome {
	case "not_applied", "applied", "unknown":
	default:
		data.Outcome = "not_applied"
		if mutation {
			data.Outcome = "unknown"
		}
	}
	return protocol.FailOutcome(data.Kind, data.Message, data.Outcome, data.Context)
}

// Close lets the child finish dispatched calls and exit. Jobs it already
// submitted keep running on the platform.
func (e *External) Close() error {
	e.mu.Lock()
	process := e.process
	e.process = nil
	e.closed = true
	e.mu.Unlock()
	if process != nil {
		process.stop(e.stopTimeout)
	}
	return nil
}

func (e *External) background() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), e.timeout)
}

func (e *External) Validate(spec map[string]any) error {
	if _, err := RenderExecution(spec, e.launch); err != nil {
		return err
	}
	ctx, cancel := e.background()
	defer cancel()
	var result struct{}
	return e.call(ctx, "scheduler.validate", map[string]any{"spec": spec}, &result)
}

func (e *External) allocation(spec map[string]any, directory string) (map[string]any, error) {
	script, err := RenderExecution(spec, e.launch)
	if err != nil {
		return nil, err
	}
	return map[string]any{"spec": spec, "directory": directory, "allocation_script": script}, nil
}

func (e *External) Render(spec map[string]any, directory string) (string, error) {
	params, err := e.allocation(spec, directory)
	if err != nil {
		return "", err
	}
	ctx, cancel := e.background()
	defer cancel()
	var result struct {
		Text string `json:"text"`
	}
	err = e.call(ctx, "scheduler.render", params, &result)
	return result.Text, err
}

func (e *External) Submit(ctx context.Context, spec map[string]any, directory string) (Job, error) {
	params, err := e.allocation(spec, directory)
	if err != nil {
		return Job{}, err
	}
	if key := RequestKey(ctx); key != "" {
		params["request_key"] = key
	}
	var result struct {
		Job wireJob `json:"job"`
	}
	if err := e.call(ctx, "scheduler.submit", params, &result); err != nil {
		return Job{}, err
	}
	return result.Job.job(), nil
}

func (e *External) RecoverSubmission(ctx context.Context, lookup SubmissionLookup) (Job, error) {
	params := map[string]any{"directory": lookup.Directory, "since": lookup.Since.UTC().Format(time.RFC3339)}
	if lookup.NativeID != "" {
		params["native_id"] = lookup.NativeID
	}
	if lookup.Name != "" {
		params["name"] = lookup.Name
	}
	if len(lookup.Indices) > 0 {
		params["indices"] = lookup.Indices
	}
	if lookup.RequestKey != "" {
		params["request_key"] = lookup.RequestKey
	}
	var result struct {
		Job wireJob `json:"job"`
	}
	if err := e.call(ctx, "scheduler.recover_submission", params, &result); err != nil {
		return Job{}, err
	}
	return result.Job.job(), nil
}

func (e *External) QueryMany(ctx context.Context, ids []string, projectRoot string) (map[string]Job, error) {
	if len(ids) == 0 {
		return map[string]Job{}, nil
	}
	params := map[string]any{"ids": ids}
	if projectRoot != "" {
		params["project_root"] = projectRoot
	}
	return e.jobMap(ctx, "scheduler.query_many", params, ids)
}

func (e *External) History(ctx context.Context, ids []string) (map[string]Job, error) {
	if len(ids) == 0 {
		return map[string]Job{}, nil
	}
	return e.jobMap(ctx, "scheduler.history", map[string]any{"ids": ids}, ids)
}

// jobMap keeps only requested IDs whose key agrees with the reported native ID.
func (e *External) jobMap(ctx context.Context, method string, params map[string]any, ids []string) (map[string]Job, error) {
	var result struct {
		Jobs map[string]wireJob `json:"jobs"`
	}
	if err := e.call(ctx, method, params, &result); err != nil {
		return nil, err
	}
	wanted := make(map[string]bool, len(ids))
	for _, id := range ids {
		wanted[id] = true
	}
	jobs := make(map[string]Job, len(result.Jobs))
	for id, item := range result.Jobs {
		if !wanted[id] || item.NativeID != id {
			return nil, e.failure("SCHEDULER_UNAVAILABLE", "External Scheduler answered for an unrequested job", map[string]any{"method": method, "native_id": id})
		}
		jobs[id] = item.job()
	}
	return jobs, nil
}

func (e *External) List(ctx context.Context, projectRoot string) ([]Job, error) {
	params := map[string]any{}
	if projectRoot != "" {
		params["project_root"] = projectRoot
	}
	return e.jobList(ctx, "scheduler.list", params)
}

func (e *External) HistoryRange(ctx context.Context, since, until time.Time) ([]Job, error) {
	return e.jobList(ctx, "scheduler.history_range", map[string]any{
		"since": since.UTC().Format(time.RFC3339), "until": until.UTC().Format(time.RFC3339),
	})
}

func (e *External) jobList(ctx context.Context, method string, params map[string]any) ([]Job, error) {
	var result struct {
		Jobs []wireJob `json:"jobs"`
	}
	if err := e.call(ctx, method, params, &result); err != nil {
		return nil, err
	}
	jobs := make([]Job, len(result.Jobs))
	for i, item := range result.Jobs {
		jobs[i] = item.job()
	}
	return jobs, nil
}

func (e *External) Requeue(ctx context.Context, job Job) error {
	var result struct{}
	return e.call(ctx, "scheduler.requeue", map[string]any{"job": toWire(job)}, &result)
}

func (e *External) Cancel(ctx context.Context, job Job) (map[string]any, error) {
	var result struct {
		Result map[string]any `json:"result"`
	}
	if err := e.call(ctx, "scheduler.cancel", map[string]any{"job": toWire(job)}, &result); err != nil {
		return nil, err
	}
	return result.Result, nil
}

func (e *External) Connect(ctx context.Context, job Job) (map[string]any, error) {
	var result struct {
		Connection map[string]any `json:"connection"`
	}
	if err := e.call(ctx, "scheduler.connect", map[string]any{"job": toWire(job)}, &result); err != nil {
		return nil, err
	}
	return result.Connection, nil
}

// wireJob is the snake_case form of Job on the external Scheduler protocol.
type wireJob struct {
	NativeID         string         `json:"native_id"`
	Incarnation      string         `json:"incarnation"`
	State            string         `json:"state"`
	Source           string         `json:"source"`
	RawState         string         `json:"raw_state"`
	ExitCode         *int           `json:"exit_code,omitempty"`
	FailureReason    string         `json:"failure_reason,omitempty"`
	NativeDiagnostic map[string]any `json:"native_diagnostic,omitempty"`
	Members          []wireJob      `json:"members,omitempty"`
	Workdir          *string        `json:"workdir,omitempty"`
	Name             *string        `json:"name,omitempty"`
	Comment          *string        `json:"comment,omitempty"`
	StdoutPath       *string        `json:"stdout_path,omitempty"`
	StderrPath       *string        `json:"stderr_path,omitempty"`
	SubmittedAt      *string        `json:"submitted_at,omitempty"`
	StartedAt        *string        `json:"started_at,omitempty"`
	EndedAt          *string        `json:"ended_at,omitempty"`
}

func (w wireJob) job() Job {
	job := Job{
		NativeID: w.NativeID, Incarnation: w.Incarnation, State: w.State, Source: w.Source,
		RawState: w.RawState, ExitCode: w.ExitCode, FailureReason: w.FailureReason,
		NativeDiagnostic: w.NativeDiagnostic, Workdir: w.Workdir, Name: w.Name, Comment: w.Comment,
		StdoutPath: w.StdoutPath, StderrPath: w.StderrPath, SubmittedAt: w.SubmittedAt,
		StartedAt: w.StartedAt, EndedAt: w.EndedAt,
	}
	for _, member := range w.Members {
		job.Members = append(job.Members, member.job())
	}
	return job
}

func toWire(job Job) wireJob {
	source := job.Source
	if source != "queue" && source != "accounting" {
		source = "queue"
	}
	wire := wireJob{
		NativeID: job.NativeID, Incarnation: job.Incarnation, State: job.State, Source: source,
		RawState: job.RawState, ExitCode: job.ExitCode, FailureReason: job.FailureReason,
		NativeDiagnostic: job.NativeDiagnostic, Workdir: job.Workdir, Name: job.Name, Comment: job.Comment,
		StdoutPath: job.StdoutPath, StderrPath: job.StderrPath, SubmittedAt: job.SubmittedAt,
		StartedAt: job.StartedAt, EndedAt: job.EndedAt,
	}
	for _, member := range job.Members {
		wire.Members = append(wire.Members, toWire(member))
	}
	return wire
}

func jsonValue(value any) (any, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	var out any
	err = json.Unmarshal(encoded, &out)
	return out, err
}

func stringOf(value any) string {
	text, _ := value.(string)
	return strings.TrimSpace(text)
}
