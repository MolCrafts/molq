package watch

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MolCrafts/molq/client"
	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/rpc"
	"github.com/MolCrafts/molq/serve"
)

func TestOnceOnEmptyRegistryPrintsNothing(t *testing.T) {
	service, err := serve.Open(filepath.Join(t.TempDir(), "registry.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	var out bytes.Buffer
	err = Run(context.Background(), publicWire(t, service), Options{Interval: time.Second, Once: true, Out: &out})
	if err != nil {
		t.Fatal(err)
	}
	if out.Len() != 0 {
		t.Fatalf("output = %s", out.String())
	}
}

func TestSlowNotificationDoesNotBlockSamplingOrShutdown(t *testing.T) {
	started := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		started <- struct{}{}
		<-r.Context().Done()
	}))
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	send, stop := notifications(ctx, server.URL)
	send(map[string]any{"state": "succeeded"})
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("notification did not start")
	}
	done := make(chan struct{})
	go func() {
		for range 1024 {
			send(map[string]any{"state": "succeeded"})
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("sampling blocked behind slow recipient")
	}
	cancel()
	done = make(chan struct{})
	go func() { stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("notification prevented shutdown")
	}
}

func TestReportErrorPrintsARepeatedFailureOnce(t *testing.T) {
	var out bytes.Buffer
	reported := ""
	err := protocol.Fail("SCHEDULER_UNAVAILABLE", "ssh failed", nil)
	reportError(&out, &reported, err)
	reportError(&out, &reported, err)
	if strings.Count(out.String(), "SCHEDULER_UNAVAILABLE") != 1 {
		t.Fatalf("output = %s", out.String())
	}
	reported = ""
	reportError(&out, &reported, err)
	if strings.Count(out.String(), "SCHEDULER_UNAVAILABLE") != 2 {
		t.Fatalf("output = %s", out.String())
	}
}

func TestTheDetailOfAFailureIsNoNews(t *testing.T) {
	var out bytes.Buffer
	reported := ""
	for _, detail := range []string{"127.0.0.1:50001: reset", "127.0.0.1:50002: reset"} {
		reportError(&out, &reported, protocol.Fail("RUNTIME_UNAVAILABLE", "RPC connection failed", map[string]any{"detail": detail}))
	}
	if strings.Count(out.String(), "\n") != 1 || !strings.Contains(out.String(), "50001") {
		t.Fatalf("output = %s", out.String())
	}
}

// script answers clusters.list and jobs.observe in turn and then ends the watch.
type script struct {
	stop    context.CancelFunc
	answers []any
	params  []map[string]any
}

func (s *script) CallContext(_ context.Context, _ string, params map[string]any) (any, error) {
	answer := s.answers[0]
	s.params = append(s.params, params)
	if s.answers = s.answers[1:]; len(s.answers) == 0 {
		s.stop()
	}
	if err, ok := answer.(error); ok {
		return nil, err
	}
	return answer, nil
}

func play(t *testing.T, clusters []string, answers ...any) (*script, []string) {
	t.Helper()
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	played := &script{stop: stop, answers: answers}
	var out bytes.Buffer
	if err := Run(ctx, played, Options{Interval: time.Millisecond, Clusters: clusters, Out: &out}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	return played, strings.Split(strings.TrimSpace(out.String()), "\n")
}

func TestAFailureOfTheClusterListIsReportedAgainAfterASuccess(t *testing.T) {
	down := protocol.Fail("RUNTIME_UNAVAILABLE", "RPC connection failed", nil)
	_, lines := play(t, nil, down, down, []any{}, down, down)
	if len(lines) != 2 {
		t.Fatalf("lines = %q", lines)
	}
}

func TestResyncAndCoverageAreReportedWhenTheyChange(t *testing.T) {
	sample := func(cursor string, resync, complete bool) map[string]any {
		failures := []any{}
		if !complete {
			failures = append(failures, protocol.Fail("TRANSPORT_UNAVAILABLE", "Cannot reach the machine", nil).Data())
		}
		return map[string]any{"cursor": cursor, "resync": resync, "changes": []any{},
			"coverage": map[string]any{"complete": complete, "errors": failures}}
	}
	played, lines := play(t, []string{"hpc"},
		sample("a", true, true), sample("a", false, false), sample("a", false, false),
		sample("a", false, true), sample("b", true, true), sample("b", false, true))
	want := []string{`"watch.coverage","params":{"cluster":"hpc","complete":false`, `"complete":true,"errors":[]`, `"watch.resync","params":{"cluster":"hpc"}`}
	if len(lines) != len(want) {
		t.Fatalf("lines = %q", lines)
	}
	for i, part := range want {
		if !strings.Contains(lines[i], part) {
			t.Errorf("line %d = %s, want %s", i, lines[i], part)
		}
	}
	if last := played.params[5]; last["cursor"] != "b" || last["changes_only"] != true {
		t.Fatalf("params = %v", last)
	}
}

func TestChangesInPartsAreReadAtOnce(t *testing.T) {
	part := func(cursor string, changes ...any) map[string]any {
		return map[string]any{"cursor": cursor, "resync": false, "changes": append([]any{}, changes...)}
	}
	change := map[string]any{"state": "running"}
	played := &script{stop: func() {}, answers: []any{part("a", change, change), part("b", change), part("c")}}
	var out bytes.Buffer
	if err := Run(context.Background(), played, Options{Once: true, Clusters: []string{"hpc"}, Out: &out}); err != nil {
		t.Fatal(err)
	}
	if strings.Count(out.String(), `"events"`) != 3 || len(played.params) != 3 || played.params[2]["cursor"] != "b" {
		t.Fatalf("params = %v, output = %s", played.params, out.String())
	}

	// A cluster that never rests does not keep the watcher from the others.
	restless := &script{stop: func() {}}
	for range maxParts + 1 {
		restless.answers = append(restless.answers, part("x", change))
	}
	if err := Run(context.Background(), restless, Options{Once: true, Clusters: []string{"hpc"}, Out: &out}); err != nil {
		t.Fatal(err)
	}
	if len(restless.params) != maxParts {
		t.Fatalf("asked %d times", len(restless.params))
	}
}

func TestShellWatchOnceIgnoresUnsupportedHistory(t *testing.T) {
	root := t.TempDir()
	service, err := serve.Open(filepath.Join(root, "registry.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	if _, err := service.Call("clusters.register", map[string]any{
		"name": "local", "scheduler": "shell",
	}); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	err = Run(context.Background(), publicWire(t, service), Options{Once: true, Clusters: []string{"local"}, ProjectRoot: filepath.ToSlash(root), Out: &out})
	if err != nil {
		t.Fatal(err)
	}
	if out.Len() != 0 {
		t.Fatalf("output = %s", out.String())
	}
}

func publicWire(t *testing.T, service *serve.Service) *client.Wire {
	t.Helper()
	handler, err := rpc.Handler(service, "0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	wire := client.New(client.Options{Endpoint: server.URL, Token: "0123456789abcdef"})
	t.Cleanup(func() { _ = wire.Close() })
	return wire
}

type baselineCaller struct{ calls []string }

func (c *baselineCaller) CallContext(_ context.Context, method string, _ map[string]any) (any, error) {
	c.calls = append(c.calls, method)
	return map[string]any{"cursor": "baseline", "resync": true, "changes": []any{}}, nil
}
func TestResyncDoesNotInventTerminalEvents(t *testing.T) {
	var out bytes.Buffer
	caller := &baselineCaller{}
	err := Run(context.Background(), caller, Options{Once: true, Clusters: []string{"local"}, Out: &out})
	if err != nil || len(caller.calls) != 1 || caller.calls[0] != "jobs.observe" || out.Len() != 0 {
		t.Fatalf("calls=%v output=%s err=%v", caller.calls, out.String(), err)
	}
}

type failedCaller struct{}

func (failedCaller) CallContext(context.Context, string, map[string]any) (any, error) {
	return nil, protocol.Fail("CLUSTER_NOT_FOUND", "missing cluster", nil)
}

func TestOnceFailureAlreadyReported(t *testing.T) {
	for _, clusters := range [][]string{nil, {"first", "second"}} {
		var out bytes.Buffer
		err := Run(context.Background(), failedCaller{}, Options{Once: true, Clusters: clusters, Out: &out})
		var reported *ReportedError
		if !errors.As(err, &reported) {
			t.Fatalf("error = %v", err)
		}
		count := 1
		if len(clusters) > 0 {
			count = len(clusters)
		}
		if strings.Count(out.String(), "CLUSTER_NOT_FOUND") != count {
			t.Fatalf("output = %s", out.String())
		}
	}
}
