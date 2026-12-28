package main

import (
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/mattn/go-isatty"

	"github.com/MolCrafts/molq/protocol"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		if result, ok := err.(commandExit); ok {
			os.Exit(result.code)
		}
		if item, ok := err.(*protocol.Error); ok {
			emit(item)
			os.Exit(protocol.Current().ExitCode(item.Kind))
		}
		emit(protocol.Fail("INTERNAL_ERROR", err.Error(), nil))
		os.Exit(protocol.Current().ExitCode("INTERNAL_ERROR"))
	}
}

type commandExit struct{ code int }

func (e commandExit) Error() string { return fmt.Sprintf("command exit %d", e.code) }

var forceJSON bool

func peelJSON(args []string) ([]string, bool) {
	force := false
	var kept []string
	for i := 0; i < len(args); i++ {
		if args[i] == "--" {
			kept = append(kept, args[i:]...)
			break
		}
		if args[i] == "--json" {
			force = true
			continue
		}
		kept = append(kept, args[i])
	}
	return kept, force
}

func run(args []string) error {
	args, forceJSON = peelJSON(args)
	args = peelGlobals(args)
	if wantsHelp(args) {
		printHelp(args)
		return nil
	}
	if len(args) > 0 && (args[0] == "--version" || args[0] == "version") {
		return printJSON(map[string]any{"version": protocol.Current().Release()})
	}
	if len(args) == 0 {
		printHelp(nil)
		return nil
	}
	switch args[0] {
	case "ping":
		return runPing(args[1:])
	case "health":
		return runHealth(args[1:])
	case "doctor":
		return runDoctor(args[1:])
	}
	if args[0] == "rpc" {
		return callRPC(args[1:])
	}
	if args[0] == "watch" {
		return runWatch(args[1:])
	}
	if args[0] != "serve" {
		return runCommand(args[0], args[1:])
	}
	return runServe(args[1:])
}

// peelGlobals moves the connection options in front of the words of a command, so
// that they may stand anywhere, also among the options of rsync.
func peelGlobals(args []string) []string {
	var flags []string
	var positionals []string
	for i := 0; i < len(args); i++ {
		if args[i] == "--" {
			positionals = append(positionals, args[i:]...)
			break
		}
		name, _, attached := strings.Cut(args[i], "=")
		_, global := connectionOptions[name]
		if global || (name == transferDeadlineOption && len(positionals) > 0 && positionals[0] == "transfer") {
			if attached {
				flags = append(flags, args[i])
				continue
			}
			if i+1 < len(args) {
				flags = append(flags, args[i], args[i+1])
				i++
				continue
			}
		}
		positionals = append(positionals, args[i])
	}
	if len(positionals) == 0 {
		return flags
	}
	return append(append([]string{positionals[0]}, flags...), positionals[1:]...)
}

func callRPC(args []string) error {
	flags, positionals, err := parseOptions("rpc", args)
	if err != nil {
		return err
	}
	if len(positionals) != 1 {
		return protocol.Fail("INVALID_INPUT", "usage: molq rpc METHOD", nil)
	}
	method := positionals[0]
	if !slices.Contains(protocol.Current().Methods(), method) {
		return protocol.Fail("METHOD_NOT_FOUND", "Unknown RPC method", map[string]any{"method": method})
	}
	paramsText := first(flags["--params"])
	if paramsText == "" {
		paramsText = "{}"
	}
	parsed, err := readJSON(paramsText)
	if err != nil {
		return err
	}
	body, ok := parsed.(map[string]any)
	if !ok {
		return protocol.Fail("INVALID_INPUT", "Named RPC params must be an object", nil)
	}
	wire, err := newCaller(flags)
	if err != nil {
		return err
	}
	defer wire.Close()
	result, err := wire.Call(method, body)
	if err != nil {
		return err
	}
	if err := printJSON(result); err != nil {
		return err
	}
	if hasCoverageErrors(result) {
		return commandExit{8}
	}
	return nil
}

func hasCoverageErrors(result any) bool {
	body, ok := result.(map[string]any)
	if !ok {
		return false
	}
	if body["partial_failure"] == true {
		return true
	}
	coverage, ok := body["coverage"].(map[string]any)
	if !ok {
		return false
	}
	switch errors := coverage["errors"].(type) {
	case []any:
		return len(errors) > 0
	case []map[string]any:
		return len(errors) > 0
	default:
		return false
	}
}

func emit(err *protocol.Error) {
	if !forceJSON && isatty.IsTerminal(os.Stdout.Fd()) {
		fmt.Fprint(os.Stdout, formatError(err))
		return
	}
	payload := map[string]any{
		"jsonrpc": "2.0",
		"id":      nil,
		"error":   map[string]any{"code": -32000, "message": err.Error(), "data": err.Data()},
	}
	encoded, _ := json.Marshal(payload)
	fmt.Fprintln(os.Stdout, string(encoded))
}
