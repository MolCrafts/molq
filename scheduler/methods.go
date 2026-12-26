package scheduler

import (
	"context"
	"strconv"
	"time"

	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/transport"
)

type core struct {
	transport transport.Transport
	cluster   map[string]any
}

func unsupported(message string) error {
	return protocol.Fail("SCHEDULER_UNSUPPORTED", message, nil)
}

func explainedTransport(kind string) bool {
	switch kind {
	case "AUTH_REQUIRED", "PERMISSION_DENIED", "TRANSPORT_UNAVAILABLE", "CONNECTION_TIMEOUT":
		return true
	default:
		return false
	}
}

func withCommand(item *protocol.Error, command string) *protocol.Error {
	if item.Context == nil {
		item.Context = map[string]any{}
	}
	if _, ok := item.Context["command"]; !ok {
		item.Context["command"] = command
	}
	return item
}

func (c *core) native(ctx context.Context, argv []string, mutation bool, input []byte, hasInput bool) (string, error) {
	return c.nativeWithLabel(ctx, argv, argv[0], mutation, input, hasInput)
}

func (c *core) nativeWithLabel(ctx context.Context, argv []string, command string, mutation bool, input []byte, hasInput bool) (string, error) {
	result, err := c.transport.Run(ctx, argv, 30*time.Second, input, hasInput)
	if err != nil {
		return "", unanswered(err, command, mutation)
	}
	if result.ReturnCode != 0 {
		kind := "SCHEDULER_UNAVAILABLE"
		outcome := "not_applied"
		if mutation && result.ReturnCode == 255 {
			kind = "OUTCOME_UNKNOWN"
			outcome = "unknown"
		} else if mutation {
			kind = "SUBMISSION_REJECTED"
		}
		stderr := result.Stderr
		if len(stderr) > 4096 {
			stderr = stderr[:4096]
		}
		return "", protocol.FailOutcome(kind, "Native scheduler command failed", outcome, map[string]any{
			"command": command, "returncode": result.ReturnCode, "stderr": string(stderr),
		})
	}
	return result.Text(), nil
}

// unanswered explains a command that brought no result: it never ran, or nobody
// knows what became of it.
func unanswered(err error, command string, mutation bool) error {
	item, ok := err.(*protocol.Error)
	if !ok {
		return err
	}
	if !mutation && item.Kind == "PARTIAL_FAILURE" {
		return err
	}
	dispatched := item.Context["dispatched"] != false
	// Authentication never ran the scheduler command. A dropped connection
	// after dispatch still leaves a mutation outcome unknown.
	if mutation && dispatched && item.Kind != "AUTH_REQUIRED" && item.Kind != "PERMISSION_DENIED" {
		extra := map[string]any{"command": command}
		if diagnostic, ok := item.Context["diagnostic"]; ok {
			extra["diagnostic"] = diagnostic
		}
		return protocol.FailOutcome("OUTCOME_UNKNOWN", "Native mutation outcome is unknown", "unknown", extra)
	}
	if explainedTransport(item.Kind) {
		return withCommand(item, command)
	}
	extra := map[string]any{"command": command, "cause": item.Kind, "detail": item.Message}
	if diagnostic, ok := item.Context["diagnostic"]; ok {
		extra["diagnostic"] = diagnostic
	}
	return protocol.Fail("SCHEDULER_UNAVAILABLE", "Native scheduler operation unavailable", extra)
}

func (c *core) Requeue(context.Context, Job) error {
	return unsupported("This scheduler does not support native requeue")
}

// stageScript receives a complete script before the target can submit it.
const stageScript = `umask 077
script=$(mktemp "${TMPDIR:-/tmp}/molq-script.XXXXXXXX") || exit 1
trap 'rm -f -- "$script"' EXIT
cat > "$script" && [ "$(wc -c < "$script" | tr -d '[:space:]')" = "$1" ] || exit 1
`

func (c *core) launch(unit map[string]any, payload string) (string, error) {
	intent := mapAny(unit["launch"])
	if len(intent) == 0 {
		intent = map[string]any{"kind": "direct"}
	}
	if intent["kind"] == "direct" {
		if len(mapAny(unit["placement"])) > 0 {
			return "", unsupported("Direct unit placement requires native execution-step mapping")
		}
		return payload, nil
	}
	launcher, _ := c.cluster["launcher"].(string)
	if launcher != "mpirun" && launcher != "mpiexec" {
		return "", unsupported("MPI requires an explicit mpirun/mpiexec binding for this Scheduler")
	}
	flag := "-np"
	if launcher == "mpiexec" {
		flag = "-n"
	}
	ranks, _ := protocol.Int(intent["ranks"])
	return launcher + " " + flag + " " + strconv.Itoa(ranks) + " " + payload, nil
}

func (c *core) validate(spec map[string]any) error {
	if mapAny(spec["scheduling"])["requeue"] != nil {
		return unsupported("This scheduler cannot represent native requeue policy")
	}
	if mapAny(spec["scheduling"])["array"] != nil {
		return unsupported("This scheduler cannot represent native job arrays")
	}
	units, _ := mapAny(spec["execution"])["units"].([]any)
	for _, item := range units {
		if _, err := c.launch(mapAny(item), "true"); err != nil {
			return err
		}
	}
	return nil
}

func (c *core) accepted(ctx context.Context, query func(context.Context, []string, string) (map[string]Job, error), identity string) (Job, error) {
	var last error
	for range 4 {
		jobs, err := query(ctx, []string{identity}, "")
		if err != nil {
			return Job{}, protocol.FailOutcome("OUTCOME_UNKNOWN", "Allocation accepted but native identity lookup failed", "unknown", map[string]any{"native_id": identity})
		}
		if job, ok := jobs[identity]; ok && job.Incarnation != "" {
			return job, nil
		}
		last = nil
		time.Sleep(50 * time.Millisecond)
	}
	_ = last
	return Job{}, protocol.FailOutcome("OUTCOME_UNKNOWN", "Allocation accepted but native identity evidence unavailable", "unknown", map[string]any{"native_id": identity})
}

func nonempty(value any) bool {
	switch item := value.(type) {
	case nil:
		return false
	case string:
		return item != ""
	case map[string]any:
		return len(item) > 0
	case []any:
		return len(item) > 0
	default:
		return true
	}
}
