package main

import (
	"encoding/json"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

func TestSubmissionCollectsRepeatedPresets(t *testing.T) {
	flags, positionals := splitArgs([]string{"hpc", "--project-root", "/p", "--preset", "gpu", "--preset", "long", "--", "lmp"})
	params, err := jobSubmission("preview", positionals, flags)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(params["presets"], []any{"gpu", "long"}) {
		t.Fatalf("presets = %v", params["presets"])
	}
	flags, positionals = splitArgs([]string{"hpc", "--project-root", "/p", "--preset", "gpu", "--spec", `{"execution":{"units":[]}}`})
	if params, err = jobSubmission("submit", positionals, flags); err != nil || params["presets"] == nil {
		t.Fatalf("presets with --spec: params=%v err=%v", params, err)
	}
	flags, positionals = splitArgs([]string{"hpc", "--project-root", "/p", "--preset", "--", "lmp"})
	if _, err := jobSubmission("submit", positionals, flags); err == nil {
		t.Fatal("accepted empty --preset")
	}
}

func TestProjectBindingShortcuts(t *testing.T) {
	flags, _ := splitArgs([]string{"--defaults", `{"scheduling":{"account":"old","qos":"q"},"env":{"A":"1"}}`, "--account", "chem", "--note", "grant 42"})
	params, err := projectBinding("hpc", "/home/u/p", flags)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"cluster": "hpc", "path": "/home/u/p", "note": "grant 42",
		"defaults": map[string]any{"scheduling": map[string]any{"account": "chem", "qos": "q"}, "env": map[string]any{"A": "1"}},
	}
	if !reflect.DeepEqual(params, want) {
		t.Fatalf("params = %v", params)
	}
	if _, err := projectBinding("hpc", "/p", map[string][]string{}); err == nil {
		t.Fatal("accepted an empty binding")
	}
}

// TestPreferenceCommandsRoute checks that each verb reaches its RPC method;
// layering itself is a serve concern.
func TestPreferenceCommandsRoute(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("local POSIX target execution")
	}
	binary, err := clientExecutable()
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	project, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	molq := func(args ...string) any {
		t.Helper()
		base := []string{"--registry", filepath.Join(root, "registry.db"), "--config", filepath.Join(root, "config.json"), "--json"}
		output, err := exec.Command(binary, append(base, args...)...).CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %v\n%s", args, err, output)
		}
		var response struct{ Result any }
		if err := json.Unmarshal(output, &response); err != nil {
			t.Fatalf("%v: %s", args, output)
		}
		return response.Result
	}
	molq("cluster", "register", "--definition", `{"name":"hpc","scheduler":"slurm"}`)
	molq("preset", "set", "gpu", "--value", `{"scheduling":{"partition":"gpu"}}`)
	molq("project", "set", "hpc", project, "--account", "chem")
	for _, check := range []struct {
		args []string
		ok   func(any) bool
	}{
		{[]string{"preset", "get", "gpu"}, func(r any) bool { return r.(map[string]any)["value"] != nil }},
		{[]string{"preset", "list"}, func(r any) bool { return len(r.([]any)) == 1 }},
		{[]string{"project", "list", "hpc"}, func(r any) bool { return len(r.([]any)) == 1 }},
		{[]string{"job", "preview", "hpc", "--project-root", project, "--preset", "gpu", "--", "true"},
			func(r any) bool { return strings.Contains(r.(map[string]any)["script"].(string), "--partition=gpu") }},
		{[]string{"preset", "remove", "gpu"}, func(r any) bool { return r.(map[string]any)["removed"] == true }},
		{[]string{"project", "remove", "hpc", project}, func(r any) bool { return r.(map[string]any)["removed"] == true }},
	} {
		if result := molq(check.args...); !check.ok(result) {
			t.Fatalf("%v = %v", check.args, result)
		}
	}
}
