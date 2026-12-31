package main

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/MolCrafts/molq/protocol"
)

func TestRetiredListNamesJobList(t *testing.T) {
	err := run([]string{"list", "Arrhenius"})
	failure, ok := err.(*protocol.Error)
	if !ok || failure.Kind != "INVALID_INPUT" || !strings.Contains(failure.Message, "molq job list CLUSTER") {
		t.Fatalf("err=%v", err)
	}
}

func TestRetiredClustersNamesCluster(t *testing.T) {
	err := run([]string{"clusters"})
	failure, ok := err.(*protocol.Error)
	if !ok || !strings.Contains(failure.Message, "molq cluster list") {
		t.Fatalf("err=%v", err)
	}
}

func TestJobListTable(t *testing.T) {
	text := renderJobs(map[string]any{"snapshots": []any{
		map[string]any{
			"name": "pbix-npt", "state": "running", "submitted_at": "2026-11-06T19:45:00Z",
			"ref": map[string]any{"native_id": "4927785"},
		},
	}})
	if !strings.Contains(text, "NATIVE_ID") || !strings.Contains(text, "4927785") || !strings.Contains(text, "pbix-npt") {
		t.Fatal(text)
	}
}

func TestEmptyJobListTable(t *testing.T) {
	text := renderJobs(map[string]any{"snapshots": []any{}})
	if !strings.Contains(text, "(none)") {
		t.Fatal(text)
	}
}

func TestClusterListTable(t *testing.T) {
	text := renderClusters([]any{map[string]any{
		"name": "Arrhenius", "scheduler": "slurm", "revision": json.Number("2"),
		"transport": map[string]any{"kind": "ssh", "alias": "Arrhenius"},
	}, map[string]any{
		"name": "box", "scheduler": "shell", "revision": json.Number("1"), "machine": map[string]any{"state": "opening"},
	}})
	if !strings.Contains(text, "Arrhenius") || !strings.Contains(text, "ssh Arrhenius") || !strings.Contains(text, "machine opening") || !strings.Contains(text, "slurm") {
		t.Fatal(text)
	}
	if strings.Contains(text, "2.000") {
		t.Fatal(text)
	}
}

func TestFormatErrorShowsDiagnostic(t *testing.T) {
	text := formatError(protocol.Fail("AUTH_REQUIRED", "SSH authentication was rejected", map[string]any{
		"command": "squeue", "diagnostic": "Permission denied (keyboard-interactive).",
	}))
	for _, part := range []string{"AUTH_REQUIRED", "squeue", "keyboard-interactive"} {
		if !strings.Contains(text, part) {
			t.Fatal(text)
		}
	}
}

func TestFormatErrorHidesNothing(t *testing.T) {
	text := formatError(protocol.FailOutcome("OUTCOME_UNKNOWN", "Submission was cut off", "unknown", map[string]any{
		"stderr": "line one\nline two\n", "reason": "timeout", "path": "/p", "limits": map[string]any{"bytes": 5}, "empty": "",
	}))
	for _, part := range []string{"outcome: unknown\n", "stderr:\nline one\nline two\n", "reason: timeout\n", "path: /p\n", "limits: {\"bytes\":5}\n"} {
		if !strings.Contains(text, part) {
			t.Errorf("lacks %q:\n%s", part, text)
		}
	}
	if strings.Contains(text, "empty") {
		t.Error(text)
	}
}

func TestTablesNameMorePagesAndMachinesOfSingleJobs(t *testing.T) {
	if text := renderJobs(map[string]any{"snapshots": []any{}, "next_after": "abc"}); !strings.Contains(text, "--after abc") {
		t.Error(text)
	}
	if text := renderJobs(map[string]any{"snapshots": []any{}, "next_after": nil}); strings.Contains(text, "--after") {
		t.Error(text)
	}
	text := renderClusters([]any{map[string]any{"name": "box", "scheduler": "shell", "revision": json.Number("1"),
		"machine": map[string]any{"state": "closed", "jobs": []any{map[string]any{"job": "molq-1", "state": "open"}}}}})
	if !strings.Contains(text, "machine closed, 1 of single jobs") {
		t.Error(text)
	}
}

func TestProgramsShowNoConfiguration(t *testing.T) {
	program := map[string]any{"command": []any{"/opt/site/secret-tool"}, "config": map[string]any{"token": "hidden"}}
	text := renderClusters([]any{map[string]any{"name": "site", "scheduler": program, "transport": program, "revision": json.Number("1")}})
	if strings.Contains(text, "hidden") || strings.Contains(text, "map[") || strings.Contains(text, "local") || strings.Count(text, "program") != 2 {
		t.Fatal(text)
	}
}

func TestAnIncompleteJobListSaysSo(t *testing.T) {
	text := renderJobs(map[string]any{"snapshots": []any{}, "coverage": map[string]any{"complete": false, "errors": []any{
		map[string]any{"kind": "TRANSPORT_UNAVAILABLE", "message": "Cannot reach the machine", "context": map[string]any{"machine": "molq-1"}},
	}}})
	for _, part := range []string{"Incomplete", "TRANSPORT_UNAVAILABLE", "Cannot reach the machine", "molq-1"} {
		if !strings.Contains(text, part) {
			t.Fatal(text)
		}
	}
}
