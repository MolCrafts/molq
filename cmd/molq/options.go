package main

import (
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/MolCrafts/molq/protocol"
)

// optionKind says what an option takes.
type optionKind int

const (
	text    optionKind = iota
	texts              // Repeatable text.
	toggle             // No value.
	integer            // A whole number; its range is the contract's.
	count              // A whole number from 1.
	seconds            // A finite time above zero.
	port               // A TCP port.
)

// maxSeconds keeps a time within what a Duration holds.
const maxSeconds = 1e9

type options map[string]optionKind

// connectionOptions choose the serve process, for every command.
var connectionOptions = options{"--registry": text, "--config": text, "--endpoint": text, "--token": text}

var submissionOptions = options{
	"--project-root": text, "--preset": texts, "--spec": text, "--name": text, "--comment": text,
	"--partition": text, "--account": text, "--nodes": count, "--tasks": count, "--cpus-per-task": count,
	"--memory-bytes": text, "--time-limit-seconds": count, "--image": text, "--gpu-watchdog": text,
}

// commandOptions is the one list of what each command accepts, beside the
// connectionOptions, which serve does not have: it is the other end. transfer is
// not here, because its options are rsync's.
var commandOptions = map[string]options{
	"ping": {}, "health": {}, "doctor": {}, "discover": {},
	"rpc":              {"--params": text},
	"watch":            {"--cluster": texts, "--project-root": text, "--interval": seconds, "--once": toggle},
	"serve":            {"--stdio": toggle, "--host": text, "--port": port, "--registry": text, "--config": text},
	"cluster list":     {},
	"cluster get":      {},
	"cluster register": {"--definition": text},
	"cluster update":   {"--definition": text, "--revision": integer},
	"cluster close":    {"--force": toggle},
	"cluster remove":   {"--revision": integer},
	"job submit":       with(submissionOptions, options{"--request-key": text}),
	"job preview":      submissionOptions,
	"job list":         {"--project-root": text, "--state": texts, "--name": text, "--limit": count, "--after": text},
	"job status":       {"--ref": text, "--consistency": text},
	"job history":      {"--since": text, "--until": text, "--state": texts, "--name": text, "--limit": integer, "--refs": text},
	"job observe":      {"--project-root": text, "--cursor": text, "--changes-only": toggle},
	"job cancel":       {"--ref": text, "--request-key": text},
	"job requeue":      {"--ref": text},
	"job logs":         {"--ref": text, "--stream": text, "--offset": integer, "--limit": integer},
	"job wait":         {"--ref": text, "--timeout": seconds, "--interval": seconds},
	"job queue-wait":   {"--since": text, "--until": text},
	"preset list":      {},
	"preset get":       {},
	"preset set":       {"--value": text},
	"preset remove":    {},
	"project list":     {},
	"project set":      {"--account": text, "--partition": text, "--qos": text, "--defaults": text, "--note": text},
	"project remove":   {},
	"image plan":       {"--profile": text, "--lock": text},
	"image build":      {"--profile": text, "--lock": text},
	"image resolve":    {},
}

func with(base, more options) options {
	out := options{}
	for _, group := range []options{base, more} {
		for name, kind := range group {
			out[name] = kind
		}
	}
	return out
}

// takesNoValue reports whether an option is a mere flag, which it is for every
// command that has it: the verb may come after it.
func takesNoValue(name string) bool {
	for _, group := range commandOptions {
		if kind, ok := group[name]; ok {
			return kind == toggle
		}
	}
	return false
}

// fullCommand names a command together with its verb, as commandOptions does.
func fullCommand(command string, positionals []string) string {
	if _, single := commandOptions[command]; !single && len(positionals) > 0 {
		return command + " " + positionals[0]
	}
	return command
}

// parseOptions splits the words after a command into options and positionals,
// and refuses an option the command does not have or a value it cannot read.
// Everything after "--" stays as it is, with the "--".
func parseOptions(command string, args []string) (map[string][]string, []string, error) {
	flags := map[string][]string{}
	var positionals []string
	missing := ""
	for i := 0; i < len(args); i++ {
		name, value, attached := strings.Cut(args[i], "=")
		switch {
		case args[i] == "--":
			positionals = append(positionals, args[i:]...)
			i = len(args)
		case !strings.HasPrefix(name, "--"):
			positionals = append(positionals, args[i])
		case attached:
			flags[name] = append(flags[name], value)
		case takesNoValue(name):
			flags[name] = append(flags[name], "")
		case i+1 < len(args) && !strings.HasPrefix(args[i+1], "--"):
			i++
			flags[name] = append(flags[name], args[i])
		default:
			missing = name
		}
	}
	known, ok := commandOptions[fullCommand(command, positionals)]
	if !ok {
		return flags, positionals, nil // The command itself is wrong, and says so.
	}
	if command != "serve" {
		known = with(connectionOptions, known)
	}
	if missing != "" {
		if _, ok := known[missing]; !ok {
			return nil, nil, optionError("Unknown option", command, missing)
		}
		return nil, nil, optionError("The option needs a value", command, missing)
	}
	return flags, positionals, checkOptions(command, known, flags)
}

func checkOptions(command string, known options, flags map[string][]string) error {
	for _, name := range slices.Sorted(maps.Keys(flags)) {
		kind, ok := known[name]
		if !ok {
			return optionError("Unknown option", command, name)
		}
		if err := checkOption(command, name, kind, flags[name]); err != nil {
			return err
		}
	}
	return nil
}

func checkOption(command, name string, kind optionKind, values []string) error {
	if len(values) > 1 && kind != texts {
		return optionError("The option may be given once", command, name)
	}
	// An empty value is most often an unset variable of a shell. Taken for "not
	// given", it would choose the default registry, for one.
	switch empty := slices.Contains(values, ""); {
	case empty && kind != toggle:
		return optionError("The option needs a value", command, name)
	case kind == toggle && slices.ContainsFunc(values, func(value string) bool { return value != "" }):
		return optionError("The option takes no value", command, name)
	}
	switch kind {
	case port:
		if number, err := strconv.Atoi(values[0]); err != nil || number < 1 || number > 65535 {
			return optionError("Expected a port from 1 to 65535", command, name)
		}
	case integer, count:
		if number, err := strconv.Atoi(values[0]); err != nil || (kind == count && number < 1) {
			return optionError(map[optionKind]string{integer: "Expected a whole number", count: "Expected a positive integer"}[kind], command, name)
		}
	case seconds:
		if number, err := strconv.ParseFloat(values[0], 64); err != nil || math.IsNaN(number) || number <= 0 || number > maxSeconds {
			return optionError("Expected a positive number of seconds", command, name)
		}
	}
	return nil
}

func optionError(message, command, name string) error {
	return protocol.Fail("INVALID_INPUT", message, map[string]any{"command": command, "option": name})
}

// integerOption reads a number that parseOptions has checked.
func integerOption(flags map[string][]string, name string, fallback int) int {
	if number, err := strconv.Atoi(first(flags[name])); err == nil {
		return number
	}
	return fallback
}

// secondsOption reads a time that parseOptions has checked.
func secondsOption(flags map[string][]string, name string, fallback float64) float64 {
	if number, err := strconv.ParseFloat(first(flags[name]), 64); err == nil {
		return number
	}
	return fallback
}
