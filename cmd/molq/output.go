package main

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"

	"github.com/MolCrafts/molq/protocol"
	"github.com/mattn/go-isatty"
)

func present(view string, result any) error {
	if !forceJSON && isatty.IsTerminal(os.Stdout.Fd()) {
		if text, ok := humanView(view, result); ok {
			fmt.Fprint(os.Stdout, text)
			return nil
		}
	}
	return printJSON(result)
}

func humanView(view string, result any) (string, bool) {
	switch view {
	case "cluster list":
		rows, ok := result.([]any)
		if !ok {
			return "", false
		}
		return renderClusters(rows), true
	case "job list":
		body, ok := result.(map[string]any)
		if !ok {
			return "", false
		}
		return renderJobs(body), true
	default:
		return "", false
	}
}

func renderClusters(items []any) string {
	rows := make([][]string, 0, len(items))
	for _, item := range items {
		cluster, _ := item.(map[string]any)
		rows = append(rows, []string{
			cell(cluster["name"]),
			programCell(cluster["scheduler"]),
			transportCell(cluster),
			cell(cluster["revision"]),
		})
	}
	return table([]string{"NAME", "SCHEDULER", "TRANSPORT", "REVISION"}, rows)
}

func renderJobs(body map[string]any) string {
	raw, _ := body["snapshots"].([]any)
	rows := make([][]string, 0, len(raw))
	for _, item := range raw {
		snap, _ := item.(map[string]any)
		ref, _ := snap["ref"].(map[string]any)
		rows = append(rows, []string{
			cell(ref["native_id"]),
			cell(snap["name"]),
			cell(snap["state"]),
			cell(snap["submitted_at"]),
		})
	}
	return table([]string{"NATIVE_ID", "NAME", "STATE", "SUBMITTED"}, rows) + renderMore(body) + renderMissing(body)
}

// renderMore says that --limit has cut the list, and how to go on.
func renderMore(body map[string]any) string {
	if after, _ := body["next_after"].(string); after != "" {
		return "\nMore jobs: --after " + after + "\n"
	}
	return ""
}

// renderMissing says which part of a query got no answer, so that a short table
// is not taken for a complete one.
func renderMissing(body map[string]any) string {
	failures, _ := mapValue(body["coverage"])["errors"].([]any)
	if len(failures) == 0 {
		return ""
	}
	var b strings.Builder
	b.WriteString("\nIncomplete, because of:\n")
	for _, item := range failures {
		failure := mapValue(item)
		b.WriteString(formatError(protocol.Fail(cell(failure["kind"]), cell(failure["message"]), mapValue(failure["context"]))))
	}
	return b.String()
}

// programCell names a program of the site without its command or its config,
// which may hold what is nobody else's business.
func programCell(value any) string {
	if argv, _ := protocol.Program(value); len(argv) > 0 {
		return "program"
	}
	return cell(value)
}

func transportCell(cluster map[string]any) string {
	if machine, ok := cluster["machine"].(map[string]any); ok {
		text := "machine " + cell(machine["state"])
		if jobs, _ := machine["jobs"].([]any); len(jobs) > 0 {
			text += fmt.Sprintf(", %d of single jobs", len(jobs))
		}
		return text
	}
	item, ok := cluster["transport"].(map[string]any)
	if !ok {
		return "local"
	}
	if argv, _ := protocol.Program(item); len(argv) > 0 {
		return "program"
	}
	kind, _ := item["kind"].(string)
	alias, _ := item["alias"].(string)
	if kind == "" {
		return "local"
	}
	if alias == "" {
		return kind
	}
	return kind + " " + alias
}

func cell(value any) string {
	switch item := value.(type) {
	case nil:
		return "-"
	case string:
		if item == "" {
			return "-"
		}
		return item
	default:
		text := fmt.Sprint(item)
		if text == "" || text == "<nil>" {
			return "-"
		}
		return text
	}
}

func table(headers []string, rows [][]string) string {
	width := make([]int, len(headers))
	for i, header := range headers {
		width[i] = len(header)
	}
	for _, row := range rows {
		for i, value := range row {
			if i < len(width) && len(value) > width[i] {
				width[i] = len(value)
			}
		}
	}
	var b strings.Builder
	write := func(values []string) {
		for i, value := range values {
			if i > 0 {
				b.WriteString("  ")
			}
			b.WriteString(value)
			if i < len(values)-1 && i < len(width) {
				padding := width[i] - len(value)
				if padding > 0 {
					b.WriteString(strings.Repeat(" ", padding))
				}
			}
		}
		b.WriteByte('\n')
	}
	write(headers)
	if len(rows) == 0 {
		b.WriteString("(none)\n")
		return b.String()
	}
	for _, row := range rows {
		write(row)
	}
	return b.String()
}

// formatError prints everything the JSON form has: first what explains most
// errors, then the rest of the context by name.
func formatError(err *protocol.Error) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s\n%s\n", err.Kind, err.Message)
	if err.Outcome != "" && err.Outcome != "not_applied" {
		fmt.Fprintf(&b, "outcome: %s\n", err.Outcome)
	}
	keys := []string{"command", "returncode", "cause", "reason", "detail", "path", "alias", "cluster", "machine", "option", "word"}
	last := []string{"diagnostic", "stderr"}
	for _, key := range slices.Sorted(maps.Keys(err.Context)) {
		if !slices.Contains(keys, key) && !slices.Contains(last, key) {
			keys = append(keys, key)
		}
	}
	for _, key := range append(keys, last...) {
		text := contextText(err.Context[key])
		switch {
		case text == "":
		case strings.Contains(text, "\n"):
			fmt.Fprintf(&b, "%s:\n%s\n", key, text)
		default:
			fmt.Fprintf(&b, "%s: %s\n", key, text)
		}
	}
	return b.String()
}

func contextText(value any) string {
	switch item := value.(type) {
	case nil:
		return ""
	case string:
		return strings.TrimRight(item, "\n")
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return fmt.Sprint(value)
	}
	return string(encoded)
}
