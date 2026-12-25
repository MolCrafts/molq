package scheduler

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MolCrafts/molq/protocol"
)

const fixtureEnv = "EXTERNAL_SCHEDULER_FIXTURE"

func TestMain(m *testing.M) {
	if os.Getenv(fixtureEnv) == "1" {
		fakePlugin(os.Args[1:])
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// fakePlugin is a minimal external Scheduler speaking the stdio protocol.
func fakePlugin(args []string) {
	mode := args[0]
	if mode == "crash-once" || mode == "hang-once" {
		marker := args[1]
		if _, err := os.Stat(marker); err != nil {
			_ = os.WriteFile(marker, []byte("1"), 0o600)
		} else {
			mode = "ok"
		}
	}
	if mode == "mismatch-holding-stdout" {
		// A background grandchild inherits stdout, so the child's stdout never
		// reaches EOF after the child itself is killed.
		holder := exec.Command("sleep", "5")
		holder.Stdout = os.Stdout
		_ = holder.Start()
		mode = "mismatch"
	}
	fmt.Fprintln(os.Stderr, "fixture started", mode)
	reader := bufio.NewReader(os.Stdin)
	out := bufio.NewWriter(os.Stdout)
	reply := func(id any, result any) {
		encoded, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "result": result})
		out.Write(append(encoded, '\n'))
		out.Flush()
	}
	job := func(id string, state string) map[string]any {
		return map[string]any{"native_id": id, "incarnation": "uid-" + id, "state": state, "source": "queue", "raw_state": "JOB_STATE_" + strings.ToUpper(state)}
	}
	for {
		line, err := reader.ReadBytes('\n')
		if err != nil {
			return
		}
		var request struct {
			ID     any            `json:"id"`
			Method string         `json:"method"`
			Params map[string]any `json:"params"`
		}
		if json.Unmarshal(line, &request) != nil {
			return
		}
		switch request.Method {
		case "scheduler.hello":
			digest := protocol.Current().SHA256()
			if mode == "mismatch" {
				digest = strings.Repeat("0", 64)
			}
			reply(request.ID, map[string]any{"name": "fake", "molq_version": "0.9.0", "contract_sha256": digest})
			continue
		}
		if mode == "echo" {
			reply(request.ID, request.Params["tag"])
			continue
		}
		switch mode {
		case "crash-once":
			os.Exit(3)
		case "hang-once":
			// Keeps reading but never answers: a wedged child.
			continue
		case "slow":
			time.Sleep(time.Second)
		case "bigframe":
			out.WriteString(`{"jsonrpc":"2.0","id":` + fmt.Sprint(request.ID) + `,"result":{"jobs":{},"pad":"` + strings.Repeat("x", 1100000) + "\"}}\n")
			out.Flush()
			continue
		}
		if mode == "oddkind" {
			encoded, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": request.ID, "error": map[string]any{
				"code": -32000, "message": "odd",
				"data": map[string]any{"kind": "QUOTA_GONE", "message": "quota gone", "outcome": "not_applied", "context": map[string]any{"platform": "fake"}},
			}})
			out.Write(append(encoded, '\n'))
			out.Flush()
			continue
		}
		switch request.Method {
		case "scheduler.validate":
			reply(request.ID, map[string]any{})
		case "scheduler.render":
			reply(request.ID, map[string]any{"text": "RENDER " + request.Params["directory"].(string) + "\n" + request.Params["allocation_script"].(string)})
		case "scheduler.submit":
			if mode == "reject" {
				encoded, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": request.ID, "error": map[string]any{
					"code": -32000, "message": "rejected",
					"data": map[string]any{"kind": "SUBMISSION_REJECTED", "message": "quota exceeded", "outcome": "not_applied", "context": map[string]any{"platform": "fake"}},
				}})
				out.Write(append(encoded, '\n'))
				out.Flush()
				continue
			}
			result := job("j1", "queued")
			result["name"] = request.Params["request_key"]
			reply(request.ID, map[string]any{"job": result})
		case "scheduler.query_many":
			state := "running"
			if mode == "badstate" {
				state = "exploded"
			}
			jobs := map[string]any{}
			for _, id := range request.Params["ids"].([]any) {
				jobs[id.(string)] = job(id.(string), state)
			}
			reply(request.ID, map[string]any{"jobs": jobs})
		case "scheduler.cancel":
			reply(request.ID, map[string]any{"result": map[string]any{"outcome": "accepted"}})
		case "scheduler.connect":
			host := "10.0.0.5"
			if mode == "badconnect" {
				host = "-oProxyCommand=evil"
			}
			reply(request.ID, map[string]any{"connection": map[string]any{"host": host, "user": "root", "port": 2222}})
		default:
			reply(request.ID, map[string]any{"jobs": []any{}})
		}
	}
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func fixture(t *testing.T, args ...string) (*External, *syncBuffer) {
	t.Setenv(fixtureEnv, "1")
	command := []any{os.Args[0]}
	for _, arg := range args {
		command = append(command, arg)
	}
	item, err := Create(map[string]any{
		"scheduler": "external",
		"transport": map[string]any{"kind": "none"},
		"external":  map[string]any{"command": command, "name": "fake", "config": map[string]any{"api": "https://example.invalid"}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	external := item.(*External)
	external.timeout = 500 * time.Millisecond
	if args[0] == "ok" {
		external.timeout = 10 * time.Second // a busy machine may need seconds to start the plugin
	}
	log := &syncBuffer{}
	external.log = log
	t.Cleanup(func() { _ = external.Close() })
	return external, log
}

func kindOf(t *testing.T, err error) *protocol.Error {
	t.Helper()
	item, ok := err.(*protocol.Error)
	if !ok {
		t.Fatalf("error = %#v, want protocol error", err)
	}
	return item
}

func simpleSpec() map[string]any {
	return map[string]any{"execution": map[string]any{
		"units": []any{map[string]any{"id": "main", "command": map[string]any{"kind": "argv", "argv": []any{"echo", "hi"}}}},
		"plan":  map[string]any{"kind": "unit", "ref": "main"},
	}}
}

func TestExternalForwardsCalls(t *testing.T) {
	external, log := fixture(t, "ok")
	ctx := context.Background()
	if err := external.Validate(simpleSpec()); err != nil {
		t.Fatal(err)
	}
	text, err := external.Render(simpleSpec(), "/shared/p/.molq/jobs/"+strings.Repeat("a", 32))
	if err != nil || !strings.HasPrefix(text, "RENDER /shared/p/.molq/jobs/") || !strings.Contains(text, "'echo' 'hi'") {
		t.Fatalf("render = %q, %v", text, err)
	}
	job, err := external.Submit(WithRequestKey(ctx, "key-1"), simpleSpec(), "/shared/p/.molq/jobs/"+strings.Repeat("a", 32))
	if err != nil || job.NativeID != "j1" || job.Incarnation != "uid-j1" || job.Name == nil || *job.Name != "key-1" {
		t.Fatalf("submit = %#v, %v", job, err)
	}
	jobs, err := external.QueryMany(ctx, []string{"j1", "j2"}, "")
	if err != nil || jobs["j2"].State != "running" || jobs["j2"].RawState != "JOB_STATE_RUNNING" {
		t.Fatalf("query = %#v, %v", jobs, err)
	}
	connection, err := external.Connect(ctx, job)
	if err != nil || connection["host"] != "10.0.0.5" || connection["user"] != "root" || connection["port"] != float64(2222) {
		t.Fatalf("connect = %#v, %v", connection, err)
	}
	result, err := external.Cancel(ctx, job)
	if err != nil || result["outcome"] != "accepted" {
		t.Fatalf("cancel = %#v, %v", result, err)
	}
	if _, err := external.HistoryRange(ctx, time.Now().Add(-time.Hour), time.Now()); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for !strings.Contains(log.String(), "molq scheduler fake: fixture started ok") && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !strings.Contains(log.String(), "molq scheduler fake: fixture started ok") {
		t.Fatalf("stderr was not forwarded: %q", log.String())
	}
}

func TestExternalContractMismatch(t *testing.T) {
	external, _ := fixture(t, "mismatch")
	_, err := external.QueryMany(context.Background(), []string{"j1"}, "")
	if item := kindOf(t, err); item.Kind != "SCHEDULER_CONTRACT_MISMATCH" {
		t.Fatalf("kind = %s", item.Kind)
	}
}

func TestExternalUnavailableCommand(t *testing.T) {
	item, err := Create(map[string]any{"scheduler": "external", "external": map[string]any{
		"command": []any{filepath.Join(t.TempDir(), "missing")}, "name": "fake",
	}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = item.QueryMany(context.Background(), []string{"j1"}, "")
	if failure := kindOf(t, err); failure.Kind != "SCHEDULER_UNAVAILABLE" {
		t.Fatalf("kind = %s", failure.Kind)
	}
	if _, err := Create(map[string]any{"scheduler": "external"}, nil); err == nil {
		t.Fatal("external binding without command accepted")
	}
}

func TestExternalRestartsAfterCrash(t *testing.T) {
	external, _ := fixture(t, "crash-once", filepath.Join(t.TempDir(), "marker"))
	_, err := external.QueryMany(context.Background(), []string{"j1"}, "")
	if item := kindOf(t, err); item.Kind != "SCHEDULER_UNAVAILABLE" {
		t.Fatalf("first call kind = %s", item.Kind)
	}
	jobs, err := external.QueryMany(context.Background(), []string{"j1"}, "")
	if err != nil || jobs["j1"].State != "running" {
		t.Fatalf("after restart = %#v, %v", jobs, err)
	}
}

func TestExternalReplacesSilentProcess(t *testing.T) {
	external, log := fixture(t, "hang-once", filepath.Join(t.TempDir(), "marker"))
	_, err := external.QueryMany(context.Background(), []string{"j1"}, "")
	if item := kindOf(t, err); item.Kind != "SCHEDULER_TIMEOUT" {
		t.Fatalf("first call kind = %s", item.Kind)
	}
	jobs, err := external.QueryMany(context.Background(), []string{"j1"}, "")
	if err != nil || jobs["j1"].State != "running" {
		t.Fatalf("after replacing the silent process = %#v, %v", jobs, err)
	}
	if !strings.Contains(log.String(), "stopped unresponsive process") {
		t.Fatalf("replacement was not logged: %q", log.String())
	}
}

func TestExternalHandshakeFailureDoesNotWaitForStdoutEOF(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses POSIX sleep as a grandchild holding stdout")
	}
	external, _ := fixture(t, "mismatch-holding-stdout")
	done := make(chan error, 1)
	go func() {
		_, err := external.QueryMany(context.Background(), []string{"j1"}, "")
		done <- err
	}()
	select {
	case err := <-done:
		if item := kindOf(t, err); item.Kind != "SCHEDULER_CONTRACT_MISMATCH" {
			t.Fatalf("kind = %s", item.Kind)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("handshake failure blocked on the child's stdout")
	}
}

func TestExternalClosedDoesNotRestart(t *testing.T) {
	external, _ := fixture(t, "ok")
	if _, err := external.QueryMany(context.Background(), []string{"j1"}, ""); err != nil {
		t.Fatal(err)
	}
	_ = external.Close()
	_, err := external.QueryMany(context.Background(), []string{"j1"}, "")
	if item := kindOf(t, err); item.Kind != "SCHEDULER_UNAVAILABLE" || item.Context["dispatched"] != false {
		t.Fatalf("call after Close = %#v", item)
	}
	external.mu.Lock()
	defer external.mu.Unlock()
	if external.process != nil {
		t.Fatal("closed External started a new process")
	}
}

func TestExternalCrashDuringSubmitIsUnknown(t *testing.T) {
	external, _ := fixture(t, "crash-once", filepath.Join(t.TempDir(), "marker"))
	_, err := external.Submit(context.Background(), simpleSpec(), "/p/.molq/jobs/"+strings.Repeat("b", 32))
	if item := kindOf(t, err); item.Kind != "OUTCOME_UNKNOWN" || item.Outcome != "unknown" {
		t.Fatalf("crash submit = %s/%s", item.Kind, item.Outcome)
	}
}

func TestExternalTimeouts(t *testing.T) {
	external, _ := fixture(t, "slow")
	ctx := context.Background()
	_, err := external.QueryMany(ctx, []string{"j1"}, "")
	if item := kindOf(t, err); item.Kind != "SCHEDULER_TIMEOUT" {
		t.Fatalf("query timeout kind = %s", item.Kind)
	}
	_, err = external.Submit(ctx, simpleSpec(), "/p/.molq/jobs/"+strings.Repeat("c", 32))
	if item := kindOf(t, err); item.Kind != "OUTCOME_UNKNOWN" || item.Outcome != "unknown" {
		t.Fatalf("submit timeout = %s/%s", item.Kind, item.Outcome)
	}
	_, err = external.Cancel(ctx, Job{NativeID: "j1", Incarnation: "uid", State: "running", Source: "queue"})
	if item := kindOf(t, err); item.Kind != "OUTCOME_UNKNOWN" || item.Outcome != "unknown" {
		t.Fatalf("cancel timeout = %s/%s", item.Kind, item.Outcome)
	}
}

func TestExternalRejectsInvalidState(t *testing.T) {
	external, _ := fixture(t, "badstate")
	_, err := external.QueryMany(context.Background(), []string{"j1"}, "")
	item := kindOf(t, err)
	if item.Kind != "SCHEDULER_UNAVAILABLE" || !strings.Contains(fmt.Sprint(item.Context["reason"]), "state") {
		t.Fatalf("bad state = %s %v", item.Kind, item.Context)
	}
}

func TestExternalFrameLimit(t *testing.T) {
	external, _ := fixture(t, "bigframe")
	_, err := external.QueryMany(context.Background(), []string{"j1"}, "")
	item := kindOf(t, err)
	if item.Kind != "SCHEDULER_UNAVAILABLE" || !strings.Contains(fmt.Sprint(item.Context["detail"]), "1 MiB") {
		t.Fatalf("frame limit = %s %v", item.Kind, item.Context)
	}
	huge := simpleSpec()
	huge["execution"].(map[string]any)["units"].([]any)[0].(map[string]any)["command"] = map[string]any{"kind": "argv", "argv": []any{"echo", strings.Repeat("y", 1100000)}}
	_, err = external.Render(huge, "/p/.molq/jobs/"+strings.Repeat("d", 32))
	if item := kindOf(t, err); item.Kind != "INVALID_INPUT" {
		t.Fatalf("oversized request = %s", item.Kind)
	}
}

func TestExternalStructuredErrorPassesThrough(t *testing.T) {
	external, _ := fixture(t, "reject")
	_, err := external.Submit(context.Background(), simpleSpec(), "/p/.molq/jobs/"+strings.Repeat("e", 32))
	item := kindOf(t, err)
	if item.Kind != "SUBMISSION_REJECTED" || item.Outcome != "not_applied" || item.Context["platform"] != "fake" {
		t.Fatalf("passthrough = %#v", item)
	}
}

func TestExternalUnknownErrorKindIsNotForwarded(t *testing.T) {
	external, _ := fixture(t, "oddkind")
	_, err := external.QueryMany(context.Background(), []string{"j1"}, "")
	item := kindOf(t, err)
	if item.Kind != "SCHEDULER_UNAVAILABLE" || item.Context["plugin_kind"] != "QUOTA_GONE" || item.Context["platform"] != "fake" {
		t.Fatalf("read call = %#v", item)
	}
	_, err = external.Submit(context.Background(), simpleSpec(), "/p/.molq/jobs/"+strings.Repeat("f", 32))
	item = kindOf(t, err)
	if item.Kind != "OUTCOME_UNKNOWN" || item.Outcome != "unknown" || item.Context["plugin_kind"] != "QUOTA_GONE" {
		t.Fatalf("mutation = %#v", item)
	}
}

func TestBuiltinSchedulersRejectContainer(t *testing.T) {
	spec := simpleSpec()
	spec["execution"].(map[string]any)["container"] = map[string]any{"image": "harbor.example/x/y@sha256:" + strings.Repeat("a", 64)}
	cluster := map[string]any{"pbs_dialect": "openpbs"}
	for _, item := range []Scheduler{NewShell(nil, cluster), NewSlurm(nil, cluster), NewPBS(nil, cluster), NewLSF(nil, cluster)} {
		err := item.Validate(spec)
		failure := kindOf(t, err)
		if failure.Kind != "SCHEDULER_UNSUPPORTED" || failure.Context["field"] != "execution.container" {
			t.Fatalf("%T container = %#v", item, failure)
		}
	}
}

func TestPluginRequestsKeepTheirOwnReplies(t *testing.T) {
	t.Setenv(fixtureEnv, "1")
	process, err := startPlugin([]string{os.Args[0], "echo"}, io.Discard, "")
	if err != nil {
		t.Fatal(err)
	}
	defer process.abandon("test done")
	var workers sync.WaitGroup
	failures := make(chan string, 400)
	for i := range 400 {
		workers.Go(func() {
			deadline := make(chan struct{})
			timer := time.AfterFunc(10*time.Second, func() { close(deadline) })
			defer timer.Stop()
			reply, err := process.request(deadline, "scheduler.echo", map[string]any{"tag": i})
			if err != nil {
				failures <- fmt.Sprintf("call %d: %v", i, err)
				return
			}
			if string(reply.result) != fmt.Sprint(i) {
				failures <- fmt.Sprintf("call %d received reply %s", i, reply.result)
			}
		})
	}
	workers.Wait()
	close(failures)
	for failure := range failures {
		t.Error(failure)
	}
}

func TestExternalRejectsOptionLikeConnection(t *testing.T) {
	external, _ := fixture(t, "badconnect")
	_, err := external.Connect(context.Background(), Job{NativeID: "j1", Incarnation: "uid-j1", State: "running", Source: "queue", RawState: "R"})
	if item := kindOf(t, err); item.Kind != "SCHEDULER_UNAVAILABLE" {
		t.Fatalf("option-like host = %#v", item)
	}
}

func TestBuiltinSchedulersHaveNoConnection(t *testing.T) {
	cluster := map[string]any{"pbs_dialect": "openpbs"}
	for _, item := range []Scheduler{NewShell(nil, cluster), NewSlurm(nil, cluster), NewPBS(nil, cluster), NewLSF(nil, cluster)} {
		_, err := item.Connect(context.Background(), Job{NativeID: "1"})
		if failure := kindOf(t, err); failure.Kind != "SCHEDULER_UNSUPPORTED" {
			t.Fatalf("%T connect = %#v", item, failure)
		}
	}
}
