package main

import (
	"reflect"
	"testing"
)

func TestListAllJoinsThePagesOfAList(t *testing.T) {
	failure := map[string]any{"kind": "TRANSPORT_UNAVAILABLE"}
	page := func(next any, complete bool, jobs ...any) map[string]any {
		failures := []any{}
		if !complete {
			failures = append(failures, failure)
		}
		return map[string]any{"next_after": next, "snapshots": append([]any{}, jobs...),
			"coverage":   map[string]any{"complete": complete, "errors": failures},
			"completion": map[string]any{"all_confirmed_terminal": complete, "successful": complete}}
	}
	list := func(pages ...map[string]any) (map[string]any, []any) {
		t.Helper()
		asked := []any{}
		result, err := listAll(func(method string, params map[string]any) (any, error) {
			if method != "jobs.list" || params["cluster"] != "hpc" || params["limit"] != pageLimit {
				t.Fatalf("%s %v", method, params)
			}
			asked = append(asked, params["after"])
			answer := pages[0]
			pages = pages[1:]
			return answer, nil
		}, map[string]any{"cluster": "hpc"})
		if err != nil {
			t.Fatal(err)
		}
		return result.(map[string]any), asked
	}

	joined, asked := list(page("a", true, "1"), page("b", true, "2"), page(nil, true))
	if !reflect.DeepEqual(asked, []any{nil, "a", "b"}) || !reflect.DeepEqual(joined["snapshots"], []any{"1", "2"}) {
		t.Fatalf("asked %v, joined %v", asked, joined)
	}
	if completion := mapValue(joined["completion"]); joined["next_after"] != nil || completion["all_confirmed_terminal"] != true || completion["successful"] != true {
		t.Fatalf("joined = %v", joined)
	}

	joined, _ = list(page("a", false, "1"), page(nil, false, "2"))
	coverage := mapValue(joined["coverage"])
	if completion := mapValue(joined["completion"]); coverage["complete"] != false || !reflect.DeepEqual(coverage["errors"], []any{failure}) || completion["all_confirmed_terminal"] != false || completion["successful"] != nil {
		t.Fatalf("joined = %v", joined)
	}
}
