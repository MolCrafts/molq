package main

import (
	"io"
	"os"
	"strings"
	"time"

	"github.com/MolCrafts/molq/protocol"
)

func runCommand(command string, args []string) error {
	if message, ok := retiredCommand(command); ok {
		return protocol.Fail("INVALID_INPUT", message, nil)
	}
	var flags map[string][]string
	var positionals []string
	var err error
	if command == "transfer" {
		flags, positionals, err = leadingGlobals(args)
	} else {
		flags, positionals, err = parseOptions(command, args)
	}
	if err != nil {
		return err
	}
	wire, err := newCaller(flags)
	if err != nil {
		return err
	}
	defer wire.Close()
	result, err := dispatchCommand(wire, command, flags, positionals)
	if err != nil {
		return err
	}
	full := fullCommand(command, positionals)
	if err := present(full, result); err != nil {
		return err
	}
	// Only a question about one job has its failure for an answer. A list or a
	// history that contains a failed job has succeeded.
	if full == "job status" || full == "job wait" {
		if successful, ok := nestedBool(result, "completion", "successful"); ok && !successful {
			return commandExit{9}
		}
	}
	if hasCoverageErrors(result) {
		return commandExit{8}
	}
	return nil
}

func retiredCommand(command string) (string, bool) {
	message, ok := map[string]string{
		"list":     "usage: molq job list CLUSTER [--state STATE] [--name NAME]",
		"clusters": "usage: molq cluster list|get|register|update|close|remove",
		"submit":   "usage: molq job submit CLUSTER --project-root PATH [--spec JSON | -- ARGV]",
		"status":   "usage: molq job status --ref JSON",
		"cancel":   "usage: molq job cancel --ref JSON",
		"requeue":  "usage: molq job requeue --ref JSON",
		"logs":     "usage: molq job logs --ref JSON",
		"wait":     "usage: molq job wait --ref JSON",
		"observe":  "usage: molq job observe CLUSTER",
		"history":  "usage: molq job history CLUSTER",
		"purge":    "molq removes the record of a job by itself, 3 days after its end",
	}[command]
	return message, ok
}

func dispatchCommand(client *caller, command string, flags map[string][]string, positionals []string) (any, error) {
	switch command {
	case "discover":
		if len(positionals) > 0 {
			return nil, protocol.Fail("INVALID_INPUT", "usage: molq discover", nil)
		}
		return client.Call("schema.discover", map[string]any{})
	case "cluster":
		return clusterCommand(client, positionals, flags)
	case "job":
		return jobCommand(client, positionals, flags)
	case "image":
		return imageCommand(client, positionals, flags)
	case "transfer":
		return transferCommand(client, positionals, flags)
	case "preset":
		return presetCommand(client, positionals, flags)
	case "project":
		return projectCommand(client, positionals, flags)
	default:
		return nil, protocol.Fail("INVALID_INPUT", "usage: molq cluster|job|preset|project|image|transfer|discover|serve|rpc|watch|ping|health|doctor", nil)
	}
}

func jobCommand(client *caller, positionals []string, flags map[string][]string) (any, error) {
	if len(positionals) == 0 {
		return nil, protocol.Fail("INVALID_INPUT", "usage: molq job list|submit|preview|status|cancel|requeue|logs|wait|history|observe|queue-wait", nil)
	}
	verb, rest := positionals[0], positionals[1:]
	switch verb {
	case "list":
		if len(rest) != 1 {
			return nil, protocol.Fail("INVALID_INPUT", "usage: molq job list CLUSTER [--state STATE] [--name NAME] [--limit N] [--after TOKEN]", nil)
		}
		params := map[string]any{"cluster": rest[0]}
		if project := first(flags["--project-root"]); project != "" {
			params["project_root"] = project
		}
		if states := flags["--state"]; len(states) > 0 {
			params["states"] = anyList(states)
		}
		if name := first(flags["--name"]); name != "" {
			params["name"] = name
		}
		if after := first(flags["--after"]); after != "" {
			params["after"] = after
		}
		if len(flags["--limit"]) > 0 {
			params["limit"] = integerOption(flags, "--limit", 0)
			return client.Call("jobs.list", params)
		}
		return listAll(client.Call, params)
	case "submit", "preview":
		params, err := jobSubmission(verb, rest, flags)
		if err != nil {
			return nil, err
		}
		return client.Call("jobs."+verb, params)
	case "status":
		ref, err := readRef(rest, flags)
		if err != nil {
			return nil, err
		}
		return client.Call("jobs.get", map[string]any{"ref": ref, "consistency": orString(first(flags["--consistency"]), "live")})
	case "cancel", "requeue":
		ref, err := readRef(rest, flags)
		if err != nil {
			return nil, err
		}
		params := map[string]any{"ref": ref}
		if key := first(flags["--request-key"]); key != "" {
			params["request_key"] = key
		}
		return client.Call("jobs."+verb, params)
	case "logs":
		ref, err := readRef(rest, flags)
		if err != nil {
			return nil, err
		}
		return client.Call("logs.read", map[string]any{
			"ref": ref, "stream": orString(first(flags["--stream"]), "stdout"),
			"offset": integerOption(flags, "--offset", 0), "limit": integerOption(flags, "--limit", 262144),
		})
	case "wait":
		return waitCommand(client, rest, flags)
	case "observe":
		if len(rest) != 1 {
			return nil, protocol.Fail("INVALID_INPUT", "usage: molq job observe CLUSTER [--cursor TOKEN] [--changes-only]", nil)
		}
		params := map[string]any{"cluster": rest[0]}
		if project := first(flags["--project-root"]); project != "" {
			params["project_root"] = project
		}
		if cursor := first(flags["--cursor"]); cursor != "" {
			params["cursor"] = cursor
		}
		if len(flags["--changes-only"]) > 0 {
			params["changes_only"] = true
		}
		return client.Call("jobs.observe", params)
	case "history":
		return historyCommand(client, rest, flags)
	case "queue-wait":
		return queueWaitCommand(client, rest, flags)

	default:
		return nil, protocol.Fail("INVALID_INPUT", "usage: molq job list|submit|preview|status|cancel|requeue|logs|wait|history|observe|queue-wait", nil)
	}
}

func clusterCommand(client *caller, positionals []string, flags map[string][]string) (any, error) {
	if len(positionals) == 0 {
		return nil, protocol.Fail("INVALID_INPUT", "usage: molq cluster list|get|register|update|close|remove", nil)
	}
	switch positionals[0] {
	case "list":
		if len(positionals) != 1 {
			return nil, protocol.Fail("INVALID_INPUT", "usage: molq cluster list", nil)
		}
		return client.Call("clusters.list", map[string]any{})
	case "get":
		if len(positionals) != 2 {
			return nil, protocol.Fail("INVALID_INPUT", "usage: molq cluster get CLUSTER", nil)
		}
		return client.Call("clusters.get", map[string]any{"cluster": positionals[1]})
	case "register":
		if len(positionals) != 1 {
			return nil, protocol.Fail("INVALID_INPUT", "usage: molq cluster register --definition JSON", nil)
		}
		definition, err := readJSON(first(flags["--definition"]))
		if err != nil {
			return nil, err
		}
		object, ok := definition.(map[string]any)
		if !ok {
			return nil, protocol.Fail("INVALID_INPUT", "Cluster definition must be an object", nil)
		}
		return client.Call("clusters.register", object)
	case "update":
		if len(positionals) != 2 {
			return nil, protocol.Fail("INVALID_INPUT", "usage: molq cluster update CLUSTER --definition JSON --revision N", nil)
		}
		definition, err := readJSON(first(flags["--definition"]))
		if err != nil {
			return nil, err
		}
		return client.Call("clusters.update", map[string]any{
			"cluster": positionals[1], "definition": definition, "expected_revision": integerOption(flags, "--revision", 0),
		})
	case "close":
		if len(positionals) != 2 {
			return nil, protocol.Fail("INVALID_INPUT", "usage: molq cluster close CLUSTER [--force]", nil)
		}
		params := map[string]any{"cluster": positionals[1]}
		if len(flags["--force"]) > 0 {
			params["force"] = true
		}
		return client.Call("clusters.close", params)
	case "remove":
		if len(positionals) != 2 {
			return nil, protocol.Fail("INVALID_INPUT", "usage: molq cluster remove CLUSTER --revision N", nil)
		}
		return client.Call("clusters.remove", map[string]any{
			"cluster": positionals[1], "expected_revision": integerOption(flags, "--revision", 0),
		})
	default:
		return nil, protocol.Fail("INVALID_INPUT", "usage: molq cluster list|get|register|update|close|remove", nil)
	}
}

func jobSubmission(verb string, positionals []string, flags map[string][]string) (map[string]any, error) {
	if len(positionals) == 0 || (len(positionals) > 1 && positionals[1] != "--") {
		return nil, protocol.Fail("INVALID_INPUT", "usage: molq job "+verb+" CLUSTER --project-root PATH [--spec JSON | -- ARGV]", nil)
	}
	scheduling := map[string]any{}
	resources := map[string]any{}
	var watchdog any
	image := ""
	for flag, values := range flags {
		value := values[0]
		switch flag {
		case "--name", "--comment", "--partition", "--account":
			scheduling[strings.TrimPrefix(flag, "--")] = value
		case "--memory-bytes":
			resources["memory_bytes"] = value
		case "--image":
			image = value
		case "--gpu-watchdog":
			gpu, err := readJSON(value)
			if err != nil {
				return nil, err
			}
			watchdog = map[string]any{"gpu": gpu}
		case "--nodes", "--tasks", "--cpus-per-task", "--time-limit-seconds":
			resources[strings.ReplaceAll(strings.TrimPrefix(flag, "--"), "-", "_")] = integerOption(flags, flag, 0)
		}
	}
	specText := first(flags["--spec"])
	if (specText != "") == (len(positionals) > 2) {
		return nil, protocol.Fail("INVALID_INPUT", "Provide exactly one of spec or argv", nil)
	}
	var spec any
	if specText != "" {
		if len(positionals) != 1 || len(scheduling)+len(resources) != 0 || watchdog != nil || image != "" {
			return nil, protocol.Fail("INVALID_INPUT", "Provide scheduling, resources, image and watchdog in --spec", nil)
		}
		value, err := readJSON(specText)
		if err != nil {
			return nil, err
		}
		spec = value
	} else {
		execution := map[string]any{"units": []any{
			map[string]any{"id": "main", "command": map[string]any{"kind": "argv", "argv": anyList(positionals[2:])}},
		}}
		if watchdog != nil {
			execution["watchdog"] = watchdog
		}
		if image != "" {
			execution["container"] = map[string]any{"image": image}
		}
		body := map[string]any{"execution": execution}
		if len(scheduling) > 0 {
			body["scheduling"] = scheduling
		}
		if len(resources) > 0 {
			body["resources"] = resources
		}
		spec = body
	}
	params := map[string]any{"cluster": positionals[0], "spec": spec, "project_root": first(flags["--project-root"])}
	if presets := flags["--preset"]; len(presets) > 0 {
		params["presets"] = anyList(presets)
	}
	if key := first(flags["--request-key"]); key != "" {
		params["request_key"] = key
	}
	return params, nil
}

func historyCommand(client *caller, positionals []string, flags map[string][]string) (any, error) {
	if len(positionals) != 1 {
		return nil, protocol.Fail("INVALID_INPUT", "usage: molq job history CLUSTER", nil)
	}
	params := map[string]any{"cluster": positionals[0]}
	if refs := first(flags["--refs"]); refs != "" {
		if len(flags["--state"]) > 0 || first(flags["--since"]) != "" || first(flags["--until"]) != "" || first(flags["--name"]) != "" || first(flags["--limit"]) != "" {
			return nil, protocol.Fail("INVALID_INPUT", "History refs are mutually exclusive with range filters", nil)
		}
		value, err := readJSON(refs)
		if err != nil {
			return nil, err
		}
		params["refs"] = value
	}
	if states := flags["--state"]; len(states) > 0 {
		params["states"] = anyList(states)
	}
	for _, name := range []string{"since", "until", "name"} {
		if value := first(flags["--"+name]); value != "" {
			params[name] = value
		}
	}
	if len(flags["--limit"]) > 0 {
		params["limit"] = integerOption(flags, "--limit", 0)
	}
	return client.Call("jobs.history", params)
}

func waitCommand(client *caller, positionals []string, flags map[string][]string) (any, error) {
	ref, err := readRef(positionals, flags)
	if err != nil {
		return nil, err
	}
	timeout := secondsOption(flags, "--timeout", 3600)
	interval := secondsOption(flags, "--interval", 1)
	deadline := time.Now().Add(time.Duration(timeout * float64(time.Second)))
	var cursor string
	for {
		if !time.Now().Before(deadline) {
			return nil, protocol.Fail("WAIT_TIMEOUT", "Foreground wait deadline reached", nil)
		}
		params := map[string]any{"refs": []any{ref}}
		if cursor != "" {
			params["cursor"] = cursor
		}
		result, err := client.Call("jobs.observe", params)
		if err != nil {
			return nil, err
		}
		body := result.(map[string]any)
		cursor = stringField(body["cursor"])
		if body["completion"].(map[string]any)["all_confirmed_terminal"] == true {
			return body, nil
		}
		delay := time.Duration(interval * float64(time.Second))
		if remaining := time.Until(deadline); remaining < delay {
			delay = remaining
		}
		if delay > 0 {
			time.Sleep(delay)
		}
	}
}

// readRef reads the job of a command that takes nothing but --ref.
func readRef(positionals []string, flags map[string][]string) (any, error) {
	if len(positionals) > 0 {
		return nil, protocol.Fail("INVALID_INPUT", "Name the job with --ref, not with a word of its own", map[string]any{"word": positionals[0]})
	}
	return readJSON(first(flags["--ref"]))
}

func readJSON(value string) (any, error) {
	var text string
	switch {
	case value == "@-":
		body, err := io.ReadAll(os.Stdin)
		if err != nil {
			return nil, protocol.Fail("INVALID_INPUT", "Cannot read JSON input", nil)
		}
		text = string(body)
	case strings.HasPrefix(value, "@"):
		body, err := os.ReadFile(value[1:])
		if err != nil {
			return nil, protocol.Fail("INVALID_INPUT", "Cannot read JSON input", map[string]any{"detail": err.Error()})
		}
		text = string(body)
	default:
		text = value
	}
	var parsed any
	if err := protocol.Unmarshal([]byte(text), &parsed); err != nil {
		return nil, protocol.Fail("INVALID_INPUT", "Cannot read JSON input", map[string]any{"detail": err.Error()})
	}
	return parsed, nil
}

func first(values []string) string {
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

func orString(value, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}

func anyList(values []string) []any {
	out := make([]any, len(values))
	for i, value := range values {
		out[i] = value
	}
	return out
}

func stringField(value any) string {
	text, _ := value.(string)
	return text
}

func mapValue(value any) map[string]any {
	item, _ := value.(map[string]any)
	if item == nil {
		return map[string]any{}
	}
	return item
}

func nestedBool(value any, key, child string) (bool, bool) {
	body, ok := value.(map[string]any)
	if !ok {
		return false, false
	}
	parent, ok := body[key].(map[string]any)
	if !ok {
		return false, false
	}
	boolean, ok := parent[child].(bool)
	return boolean, ok
}
