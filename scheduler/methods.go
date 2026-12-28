package scheduler

import (
	"context"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/transport"
)

type core struct {
	transport transport.Transport
	cluster   map[string]any
	// unclear names the errors of a native command after which the request may
	// have been carried out all the same.
	unclear []string
	// hint tells how the site can make the Scheduler remember ended jobs.
	hint string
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
	result, err := c.run(ctx, argv, command, mutation, input, hasInput)
	if err != nil {
		return "", err
	}
	if result.ReturnCode != 0 {
		return "", c.failed(result, command, mutation)
	}
	return result.Text(), nil
}

// run returns whatever the command answered, also when it failed.
func (c *core) run(ctx context.Context, argv []string, command string, mutation bool, input []byte, hasInput bool) (transport.Result, error) {
	result, err := c.transport.Run(ctx, argv, 30*time.Second, input, hasInput)
	if err != nil {
		return result, unanswered(err, command, mutation)
	}
	return result, nil
}

// failed explains a command that ended with an error. A mutation was refused,
// unless its end says that nobody knows: a lost connection, a signal, or an
// error the Scheduler is known to give after it accepted the request.
func (c *core) failed(result transport.Result, command string, mutation bool) error {
	kind, message, outcome := "SCHEDULER_UNAVAILABLE", "Native scheduler command failed", "not_applied"
	stderr := string(result.Stderr[:min(len(result.Stderr), 4096)])
	if mutation {
		kind = "SUBMISSION_REJECTED"
		code := result.ReturnCode
		if code == 255 || code < 0 || (code > 128 && code <= 128+lastSignal) || containsAny(stderr, c.unclear) {
			kind, message, outcome = "OUTCOME_UNKNOWN", "Native mutation outcome is unknown", "unknown"
		}
	}
	return protocol.FailOutcome(kind, message, outcome, map[string]any{
		"command": command, "returncode": result.ReturnCode, "stderr": stderr,
	})
}

// lastSignal is SIGXCPU, the last one that ends a command from outside. The exit
// codes of PBS, error numbers cut to eight bits, begin right after it.
const lastSignal = 24

func containsAny(text string, parts []string) bool {
	text = strings.ToLower(text)
	return slices.ContainsFunc(parts, func(part string) bool { return strings.Contains(text, strings.ToLower(part)) })
}

// keepCode ends a target script with the code of its last command. ssh reports a
// broken connection as 255, which a refusal by LSF would look like.
const keepCode = `
molq_code=$?
[ "$molq_code" -ne 255 ] || molq_code=254
exit "$molq_code"
`

// guarded is a native command whose own exit code is never 255.
func guarded(argv ...string) []string {
	return append([]string{"sh", "-c", `"$@"` + keepCode, "sh"}, argv...)
}

// submitScript stages a job script on the target and hands it over with submit,
// which finds it at $molq_script and its own arguments in "$@". So the Scheduler never
// takes a script whose end was lost on the way. The job inherits the umask of the
// account, not the one of the staging.
func (c *core) submitScript(ctx context.Context, command, submit, script string, args ...string) (string, error) {
	argv := append([]string{"sh", "-c", "molq_umask=$(umask)\n" + stageScript + "umask \"$molq_umask\"\nshift\n" + submit + keepCode, "sh", strconv.Itoa(len(script))}, args...)
	return c.nativeWithLabel(ctx, argv, command, true, []byte(script), true)
}

// cancel hands one unfinished job to the native cancel command.
func (c *core) cancel(ctx context.Context, job Job, command string) (map[string]any, error) {
	if Terminal(job.State) {
		return map[string]any{"outcome": "already_terminal"}, nil
	}
	_, err := c.nativeWithLabel(ctx, guarded(command, job.NativeID), command, true, nil, false)
	if item, ok := err.(*protocol.Error); ok && item.Kind == "SUBMISSION_REJECTED" {
		return nil, protocol.Fail("CANCEL_REJECTED", "Native cancellation rejected", item.Context)
	}
	if err != nil {
		return nil, err
	}
	return map[string]any{"outcome": "accepted"}, nil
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

func (c *core) Receipts() bool { return false }

func (c *core) HistoryRange(context.Context, time.Time, time.Time) ([]Job, error) {
	return nil, unsupported("This Scheduler does not support historical range queries")
}

func (c *core) Requeue(context.Context, Job) error {
	return unsupported("This scheduler does not support native requeue")
}

// stageScript receives a complete script before the target can submit it.
const stageScript = `umask 077
molq_script=$(mktemp "${TMPDIR:-/tmp}/molq-script.XXXXXXXX") || exit 1
trap 'rm -f -- "$molq_script"' EXIT
cat > "$molq_script" && [ "$(wc -c < "$molq_script" | tr -d '[:space:]')" = "$1" ] || exit 1
`

// ownOutput makes a job script write its output into its run directory while it
// runs, where a Scheduler would only copy it when the job has ended.
func ownOutput(directory string) string {
	return "cd -- " + quote(directory) + " || exit 126\nexec > stdout 2> stderr\n"
}

// schedulerLog receives what the Scheduler itself has to say about such a job.
const schedulerLog = "scheduler.log"

// outputPaths returns the output files of a job whose Scheduler reports output
// and errors as its files.
func outputPaths(output, errors string) (*string, *string) {
	if path.Base(output) != schedulerLog {
		return blankNil(output), blankNil(errors)
	}
	return strPtr(path.Join(path.Dir(output), "stdout")), strPtr(path.Join(path.Dir(output), "stderr"))
}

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
	unknown := map[string]any{"native_id": identity}
	if c.hint != "" {
		unknown["hint"] = c.hint
	}
	for range 4 {
		jobs, err := query(ctx, []string{identity}, "")
		if job, ok := jobs[identity]; ok && job.Incarnation != "" {
			return job, nil
		}
		if err != nil {
			unknown["cause"] = err.Error()
			return Job{}, protocol.FailOutcome("OUTCOME_UNKNOWN", "Allocation accepted but native identity lookup failed", "unknown", unknown)
		}
		select {
		case <-ctx.Done():
			return Job{}, protocol.FailOutcome("OUTCOME_UNKNOWN", "Allocation accepted but its lookup was cancelled", "unknown", unknown)
		case <-time.After(50 * time.Millisecond):
		}
	}
	return Job{}, protocol.FailOutcome("OUTCOME_UNKNOWN", "Allocation accepted but native identity evidence unavailable", "unknown", unknown)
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
