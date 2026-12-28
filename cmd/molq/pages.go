package main

import "encoding/json"

// pageLimit is the largest page of jobs.list. A page also ends where an answer
// would be too large, which one answer with every job can be.
const pageLimit = 1024

// listAll reads every page of jobs.list and puts them together as one answer.
func listAll(call func(string, map[string]any) (any, error), params map[string]any) (any, error) {
	request := map[string]any{"limit": pageLimit}
	for name, value := range params {
		request[name] = value
	}
	pages := []map[string]any{}
	for {
		answer, err := call("jobs.list", request)
		if err != nil {
			return nil, err
		}
		page := mapValue(answer)
		pages = append(pages, page)
		next, _ := page["next_after"].(string)
		if next == "" || next == request["after"] {
			return joinPages(pages), nil
		}
		request["after"] = next
	}
}

// joinPages says of all pages what each says of itself. A machine that did not
// answer for one page is named once.
func joinPages(pages []map[string]any) map[string]any {
	jobs, failures, seen := []any{}, []any{}, map[string]bool{}
	complete, terminal, successful := true, true, true
	for _, page := range pages {
		coverage, completion := mapValue(page["coverage"]), mapValue(page["completion"])
		complete = complete && coverage["complete"] == true
		listed, _ := coverage["errors"].([]any)
		for _, failure := range listed {
			key, _ := json.Marshal(failure)
			if !seen[string(key)] {
				seen[string(key)] = true
				failures = append(failures, failure)
			}
		}
		items, _ := page["snapshots"].([]any)
		if len(items) == 0 && len(pages) > 1 {
			continue // Its jobs ended since the page before.
		}
		jobs = append(jobs, items...)
		terminal = terminal && completion["all_confirmed_terminal"] == true
		successful = successful && completion["successful"] == true
	}
	terminal = terminal && complete && len(jobs) > 0
	joined := map[string]any{}
	for name, value := range pages[len(pages)-1] {
		joined[name] = value
	}
	joined["snapshots"] = jobs
	joined["coverage"] = map[string]any{"complete": complete, "errors": failures}
	joined["completion"] = map[string]any{"all_confirmed_terminal": terminal, "successful": nil}
	if terminal {
		joined["completion"] = map[string]any{"all_confirmed_terminal": true, "successful": successful}
	}
	return joined
}
