package main

import (
	"github.com/MolCrafts/molq/protocol"
)

const (
	presetUsage  = "usage: molq preset list | get NAME | set NAME --value JSON | remove NAME"
	projectUsage = "usage: molq project list [CLUSTER] | set CLUSTER PATH [--account A] [--partition P] [--qos Q] [--defaults JSON] [--note TEXT] | remove CLUSTER PATH"
)

func presetCommand(client *caller, positionals []string, flags map[string][]string) (any, error) {
	if len(positionals) == 0 {
		return nil, protocol.Fail("INVALID_INPUT", presetUsage, nil)
	}
	switch verb := positionals[0]; {
	case verb == "list" && len(positionals) == 1:
		return client.Call("presets.list", map[string]any{})
	case (verb == "get" || verb == "remove") && len(positionals) == 2:
		return client.Call("presets."+verb, map[string]any{"key": positionals[1]})
	case verb == "set" && len(positionals) == 2:
		value, err := readJSON(required(flags, "--value"))
		if err != nil {
			return nil, err
		}
		return client.Call("presets.set", map[string]any{"key": positionals[1], "value": value})
	default:
		return nil, protocol.Fail("INVALID_INPUT", presetUsage, nil)
	}
}

func projectCommand(client *caller, positionals []string, flags map[string][]string) (any, error) {
	if len(positionals) == 0 {
		return nil, protocol.Fail("INVALID_INPUT", projectUsage, nil)
	}
	switch verb := positionals[0]; {
	case verb == "list" && len(positionals) <= 2:
		params := map[string]any{}
		if len(positionals) == 2 {
			params["cluster"] = positionals[1]
		}
		return client.Call("projects.list", params)
	case verb == "remove" && len(positionals) == 3:
		return client.Call("projects.remove", map[string]any{"cluster": positionals[1], "path": positionals[2]})
	case verb == "set" && len(positionals) == 3:
		params, err := projectBinding(positionals[1], positionals[2], flags)
		if err != nil {
			return nil, err
		}
		return client.Call("projects.set", params)
	default:
		return nil, protocol.Fail("INVALID_INPUT", projectUsage, nil)
	}
}

// projectBinding builds projects.set params; scheduling shortcuts override
// the same keys from --defaults.
func projectBinding(cluster, path string, flags map[string][]string) (map[string]any, error) {
	defaults := map[string]any{}
	if text := first(flags["--defaults"]); text != "" {
		value, err := readJSON(text)
		if err != nil {
			return nil, err
		}
		object, ok := value.(map[string]any)
		if !ok {
			return nil, protocol.Fail("INVALID_INPUT", "Project defaults must be an object", nil)
		}
		defaults = object
	}
	scheduling := mapValue(defaults["scheduling"])
	for _, name := range []string{"account", "partition", "qos"} {
		if value := first(flags["--"+name]); value != "" {
			scheduling[name] = value
		}
	}
	if len(scheduling) > 0 {
		defaults["scheduling"] = scheduling
	}
	if len(defaults) == 0 {
		return nil, protocol.Fail("INVALID_INPUT", "Project binding needs --account, --partition, --qos or --defaults", nil)
	}
	params := map[string]any{"cluster": cluster, "path": path, "defaults": defaults}
	if note := first(flags["--note"]); note != "" {
		params["note"] = note
	}
	return params, nil
}

func queueWaitCommand(client *caller, positionals []string, flags map[string][]string) (any, error) {
	if len(positionals) != 1 {
		return nil, protocol.Fail("INVALID_INPUT", "usage: molq job queue-wait CLUSTER [--since RFC3339] [--until RFC3339]", nil)
	}
	params := map[string]any{"cluster": positionals[0]}
	for _, name := range []string{"since", "until"} {
		if value := first(flags["--"+name]); value != "" {
			params[name] = value
		}
	}
	return client.Call("jobs.queue_wait", params)
}
