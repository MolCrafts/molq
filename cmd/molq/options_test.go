package main

import (
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/MolCrafts/molq/protocol"
)

func parsed(t *testing.T, command string, args []string) (map[string][]string, []string) {
	t.Helper()
	flags, positionals, err := parseOptions(command, args)
	if err != nil {
		t.Fatal(err)
	}
	return flags, positionals
}

func TestWrongOptionsAreErrors(t *testing.T) {
	for _, line := range []string{
		"job list hpc --stat running",
		"job list hpc --request-key x",
		"job preview hpc --request-key x -- true",
		"job requeue --ref {} --request-key x",
		"job status --ref",
		"job status --ref {} --ref {}",
		"job status --bogus",
		"job logs --ref {} --offset ten",
		"job logs --ref {} --limit 10k",
		"job logs --ref {} --limit",
		"job history hpc --limit 1.5",
		"job wait --ref {} --timeout soon",
		"job wait --ref {} --timeout NaN",
		"job wait --ref {} --interval 0",
		"job wait --ref {} --interval +Inf",
		"job submit hpc --project-root /p --nodes 0 -- true",
		"job submit hpc --project-root /p --watchdog {} -- true",
		"cluster update hpc --definition {} --revision latest",
		"cluster remove hpc --revision 1x",
		"cluster close hpc --forced",
		"preset list --verbose",
		"project set hpc /p --acount chem",
		"image plan hpc --profile {} --lok {}",
		"ping --verbose",
		"doctor --fix yes",
		"discover --all",
		"rpc jobs.list --param {}",
		"watch --interval -5",
		"watch --cluster=",
		"serve --port 0",
		"serve --port 70000",
		"serve --endpoint http://x",
		"serve --stdio=yes",
		"cluster list --registry=",
		"job list hpc --limit 0",
	} {
		words := strings.Fields(line)
		_, _, err := parseOptions(words[0], words[1:])
		if failure, ok := err.(*protocol.Error); !ok || failure.Kind != "INVALID_INPUT" || failure.Context["option"] == nil {
			t.Errorf("%s: %v", line, err)
		}
	}
}

func TestStrayWordsAreErrors(t *testing.T) {
	for _, line := range []string{
		"job status --ref {} extra", "job cancel {}", "job wait {}", "cluster list hpc", "discover all",
		"watch hpc", "serve now",
	} {
		err := run(append([]string{"--registry", t.TempDir() + "/registry.db"}, strings.Fields(line)...))
		if failure, ok := err.(*protocol.Error); !ok || failure.Kind != "INVALID_INPUT" {
			t.Errorf("%s: %v", line, err)
		}
	}
}

func TestOptionsKeepTheirPlaces(t *testing.T) {
	flags, positionals := parsed(t, "cluster", []string{"--registry", "r.db", "--force", "close", "hpc"})
	if len(flags["--force"]) != 1 || !slices.Equal(positionals, []string{"close", "hpc"}) {
		t.Fatalf("%v %v", flags, positionals)
	}
	flags, positionals = parsed(t, "job", []string{"list", "hpc", "--state", "running", "--state=queued"})
	if len(flags["--state"]) != 2 || len(positionals) != 2 {
		t.Fatalf("%v %v", flags, positionals)
	}
	flags, positionals = parsed(t, "job", []string{"submit", "hpc", "--project-root", "/p", "--nodes", "2", "--", "x", "--unknown"})
	if integerOption(flags, "--nodes", 0) != 2 || positionals[len(positionals)-1] != "--unknown" {
		t.Fatalf("%v %v", flags, positionals)
	}
}

func TestAnEmptyValueIsAnError(t *testing.T) {
	for _, args := range [][]string{
		{"cluster", "list", "--registry", ""}, {"--config", "", "cluster", "list"}, {"serve", "--registry", ""},
		{"job", "status", "--ref", ""}, {"transfer", "--config", "", "a", "hpc:b"}, {"transfer", "--transfer-deadline=", "a", "hpc:b"},
		{"transfer", "--transfer-deadline", "3601", "a", "hpc:b"},
	} {
		err := run(args)
		if failure, ok := err.(*protocol.Error); !ok || failure.Kind != "INVALID_INPUT" || failure.Context["option"] == nil {
			t.Errorf("%q: %v", args, err)
		}
	}
}

func TestGlobalsMayStandAnywhereAndBeAttached(t *testing.T) {
	flags, words, err := leadingGlobals(peelGlobals([]string{"transfer", "-av", "--registry=r.db", "a", "hpc:b", "--transfer-deadline", "600"})[1:])
	if err != nil || first(flags["--registry"]) != "r.db" || integerOption(flags, transferDeadlineOption, 0) != 600 || !slices.Equal(words, []string{"-av", "a", "hpc:b"}) {
		t.Fatalf("%v %v %v", flags, words, err)
	}
}

// The help and the table name the same options.
func TestHelpNamesEveryOption(t *testing.T) {
	word := regexp.MustCompile(`--[a-z][a-z-]*`)
	for full, known := range commandOptions {
		command, _, _ := strings.Cut(full, " ")
		help := commandHelp[command]
		for name := range known {
			if !slices.Contains(word.FindAllString(help, -1), name) {
				t.Errorf("help of %s lacks %s", full, name)
			}
		}
		for _, line := range strings.Split(help, "\n") {
			usage := strings.TrimSpace(line)
			if usage != "molq "+full && !strings.HasPrefix(usage, "molq "+full+" ") {
				continue
			}
			for _, name := range word.FindAllString(usage, -1) {
				if _, ok := known[name]; !ok {
					t.Errorf("help of %s names %s, which it refuses", full, name)
				}
			}
		}
	}
}
