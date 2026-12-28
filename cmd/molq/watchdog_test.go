package main

import (
	"reflect"
	"testing"
)

func TestSubmissionGPUWatchdogFlag(t *testing.T) {
	flags, positionals := parsed(t, "job", []string{"submit", "hpc", "--project-root", "/p", "--gpu-watchdog", `{"action":"terminate"}`, "--", "train"})
	params, err := jobSubmission("submit", positionals[1:], flags)
	if err != nil {
		t.Fatal(err)
	}
	execution := params["spec"].(map[string]any)["execution"].(map[string]any)
	if want := map[string]any{"gpu": map[string]any{"action": "terminate"}}; !reflect.DeepEqual(execution["watchdog"], want) {
		t.Fatalf("watchdog = %v", execution["watchdog"])
	}
	flags, positionals = parsed(t, "job", []string{"submit", "hpc", "--project-root", "/p", "--gpu-watchdog", "{}", "--spec", `{"execution":{"units":[]}}`})
	if _, err := jobSubmission("submit", positionals[1:], flags); err == nil {
		t.Fatal("accepted --gpu-watchdog with --spec")
	}
}
