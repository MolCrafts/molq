package scheduler

import (
	"context"
	"encoding/json"
	"path"
	"time"

	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/transport"
)

// programLimit bounds one call of a Scheduler program.
const programLimit = 90 * time.Second

// Program is a Scheduler that a site brings along. molq writes the job script,
// keeps the queue, the budgets, the files and the output; the program only
// speaks the language of its batch system. It is run as
// "<command> validate|submit|recover|query|cancel" and exchanges JSON lines:
// the request, any number of commands it wants run on the target, the answer.
type Program struct {
	core
	argv   []string
	config any
}

// NewProgram binds one destination with a Scheduler program.
func NewProgram(target transport.Transport, cluster map[string]any) *Program {
	argv, config := protocol.Program(cluster["scheduler"])
	return &Program{core: core{transport: target, cluster: cluster}, argv: argv, config: config}
}

// programJob is a job as the program describes it.
type programJob struct {
	NativeID      string  `json:"native_id"`
	Incarnation   string  `json:"incarnation"`
	State         string  `json:"state"`
	RawState      string  `json:"raw_state"`
	ExitCode      *int    `json:"exit_code"`
	FailureReason string  `json:"failure_reason"`
	Workdir       *string `json:"workdir"`
	SubmittedAt   *string `json:"submitted_at"`
	StartedAt     *string `json:"started_at"`
	EndedAt       *string `json:"ended_at"`
}

func (p *Program) call(ctx context.Context, verb string, mutation bool, request map[string]any) (map[string]Job, error) {
	request["config"] = p.config
	jobs := map[string]Job{}
	refused, ran := false, false
	started, err := transport.Converse(ctx, append(append([]string{}, p.argv...), verb), programLimit, request, func(message []byte) (any, error) {
		var document any
		err := json.Unmarshal(message, &document)
		if err == nil {
			err = protocol.Current().ValidateDocument(document, "#/$defs/SchedulerMessage")
		}
		if err != nil {
			return nil, protocol.Fail("SCHEDULER_UNAVAILABLE", "The scheduler program gave no valid answer", map[string]any{
				"command": p.argv[0], "call": verb, "detail": err.Error(), "answer": string(message[:min(len(message), 512)]),
			})
		}
		var said struct {
			Run *struct {
				Argv  []string `json:"argv"`
				Input *string  `json:"input"`
			} `json:"run"`
			Result struct {
				Jobs []programJob `json:"jobs"`
			} `json:"result"`
			Error *protocol.Error `json:"error"`
		}
		if err := json.Unmarshal(message, &said); err != nil {
			return nil, err
		}
		switch {
		case said.Run != nil:
			var input []byte
			if said.Run.Input != nil {
				input = []byte(*said.Run.Input)
			}
			result, err := p.transport.Run(ctx, said.Run.Argv, 60*time.Second, input, said.Run.Input != nil)
			if err != nil {
				// Classified here, so the program never has to. After an earlier
				// command nobody knows what has been changed.
				refused = !ran
				return nil, unanswered(err, said.Run.Argv[0], mutation)
			}
			ran = true
			return map[string]any{"returncode": result.ReturnCode, "stdout": result.Text(), "stderr": protocol.Text(result.Stderr)}, nil
		case said.Error != nil:
			refused = true
			return nil, protocol.FailOutcome(said.Error.Kind, said.Error.Message, said.Error.Outcome, said.Error.Context)
		}
		for _, item := range said.Result.Jobs {
			if item.Incarnation == "" {
				item.Incarnation = item.NativeID
			}
			if item.RawState == "" {
				item.RawState = item.State
			}
			jobs[item.NativeID] = Job{NativeID: item.NativeID, Incarnation: item.Incarnation, State: item.State, RawState: item.RawState,
				Source: "queue", ExitCode: item.ExitCode, FailureReason: item.FailureReason, Workdir: item.Workdir,
				SubmittedAt: item.SubmittedAt, StartedAt: item.StartedAt, EndedAt: item.EndedAt}
		}
		return nil, nil
	})
	if err != nil && mutation && started && !refused {
		// It broke off, and nobody knows how far it had come.
		failure, _ := err.(*protocol.Error)
		return nil, protocol.FailOutcome("OUTCOME_UNKNOWN", "The scheduler program broke off", "unknown", failure.Context)
	}
	return jobs, err
}

func (p *Program) Validate(spec map[string]any) error {
	if err := p.validate(spec); err != nil {
		return err
	}
	_, err := p.call(context.Background(), "validate", false, map[string]any{"spec": spec})
	return err
}

// Render writes a script that needs nothing but a shell: it goes to the run
// directory by itself and keeps its output there.
func (p *Program) Render(spec map[string]any, directory string) (string, error) {
	body, err := RenderExecution(spec, p.launch)
	if err != nil {
		return "", err
	}
	return "#!/usr/bin/env bash\ncd -- " + quote(directory) + " || exit 126\nexec > stdout 2> stderr\n" + body, nil
}

func (p *Program) Submit(ctx context.Context, spec map[string]any, directory string) (Job, error) {
	script, err := p.Render(spec, directory)
	if err != nil {
		return Job{}, err
	}
	if err := p.prepareRun(ctx, directory, nil); err != nil {
		return Job{}, err
	}
	jobs, err := p.call(ctx, "submit", true, map[string]any{"spec": spec, "directory": directory, "script": script})
	if err != nil {
		return Job{}, err
	}
	return single(jobs, directory, "")
}

func (p *Program) RecoverSubmission(ctx context.Context, lookup SubmissionLookup) (Job, error) {
	jobs, err := p.call(ctx, "recover", false, map[string]any{"directory": lookup.Directory, "native_id": lookup.NativeID,
		"name": lookup.Name, "since": lookup.Since.UTC().Format(time.RFC3339)})
	if err != nil {
		return Job{}, submissionUnknown(lookup.NativeID)
	}
	return single(jobs, lookup.Directory, lookup.NativeID)
}

func single(jobs map[string]Job, directory, id string) (Job, error) {
	for _, job := range jobs {
		if len(jobs) == 1 && (id == "" || id == job.NativeID) {
			job.Workdir = &directory
			return job, nil
		}
	}
	return Job{}, submissionUnknown(id)
}

func (p *Program) QueryMany(ctx context.Context, ids []string, _ string) (map[string]Job, error) {
	if len(ids) == 0 {
		return map[string]Job{}, nil
	}
	return p.call(ctx, "query", false, map[string]any{"ids": ids})
}

func (p *Program) History(ctx context.Context, ids []string) (map[string]Job, error) {
	return p.QueryMany(ctx, ids, "")
}

// List answers nothing: serve knows every job it gave to a program.
func (p *Program) List(context.Context, string) ([]Job, error) { return nil, nil }

func (p *Program) HistoryRange(context.Context, time.Time, time.Time) ([]Job, error) {
	return nil, unsupported("This Scheduler does not support historical range queries")
}

func (p *Program) Cancel(ctx context.Context, job Job) (map[string]any, error) {
	if Terminal(job.State) {
		return map[string]any{"outcome": "already_terminal"}, nil
	}
	if _, err := p.call(ctx, "cancel", true, map[string]any{"id": job.NativeID, "incarnation": job.Incarnation}); err != nil {
		return nil, err
	}
	return map[string]any{"outcome": "accepted"}, nil
}

// In says where a job runs when its Scheduler does not.
func (j Job) In(directory string) Job {
	if directory == "" {
		return j
	}
	if j.Workdir == nil {
		j.Workdir = &directory
	}
	if j.StdoutPath == nil && j.StderrPath == nil {
		j.StdoutPath, j.StderrPath = strPtr(path.Join(directory, "stdout")), strPtr(path.Join(directory, "stderr"))
	}
	return j
}
