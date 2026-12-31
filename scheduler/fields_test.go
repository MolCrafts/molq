package scheduler

import (
	"context"
	"encoding/json"
	"maps"
	"reflect"
	"slices"
	"testing"

	"github.com/MolCrafts/molq/protocol"
)

// A field that a Scheduler neither uses nor refuses would be lost in silence,
// so every optional one of the contract is tried on every Scheduler.
func TestEveryFieldIsUsedOrRefused(t *testing.T) {
	values := map[string]map[string]any{
		"Resources": {"nodes": 2, "tasks": 2, "cpus_per_task": 3, "memory_bytes": "1073741824", "time_limit_seconds": 61,
			"accelerators": []any{map[string]any{"kind": "gpu", "quantity": 1, "scope": "per_node"}}},
		"Scheduling": {"name": "n1", "comment": "why", "partition": "p1", "account": "a1", "qos": "q1", "reservation": "r1",
			"priority": 7, "exclusive": true, "requeue": true, "array": map[string]any{"indices": []any{1, 2}},
			"dependencies": []any{map[string]any{"condition": "after", "ref": map[string]any{"native_id": "5"}}}},
		"Execution": {"env": map[string]any{"A": "1"}, "cwd": "/w", "watchdog": map[string]any{"gpu": map[string]any{"interval_seconds": 5}},
			// The plan is not optional once a spec is normalized.
			"plan": nil, "units": nil,
			// serve reads it: only a Cluster whose machines molq opens accepts it.
			"container": nil},
	}
	var contract struct {
		Defs map[string]struct{ Properties map[string]any } `json:"$defs"`
	}
	if err := json.Unmarshal(protocol.Current().Raw(), &contract); err != nil {
		t.Fatal(err)
	}
	section := map[string]string{"Resources": "resources", "Scheduling": "scheduling", "Execution": "execution"}
	ended, cancel := context.WithCancel(t.Context())
	cancel() // The submission is all that counts, not what comes of it.
	for _, cluster := range []map[string]any{
		{"scheduler": "shell"},
		{"scheduler": "shell", "capacity": map[string]any{"cpus": 8, "memory_bytes": "8589934592", "gpus": 1}},
		{"scheduler": "slurm"}, {"scheduler": "pbs", "pbs_dialect": "openpbs"}, {"scheduler": "lsf"},
	} {
		submitted := func(spec map[string]any) ([]any, error) {
			target := script()
			item, err := Create(cluster, target)
			if err != nil {
				t.Fatal(err)
			}
			if err := item.Validate(spec); err != nil {
				return nil, err
			}
			_, _ = item.Submit(ended, spec, "/p/.molq/jobs/0123456789abcdef0123456789abcdef")
			return []any{target.calls, target.inputs}, nil
		}
		plain, err := submitted(specWith(nil, nil, nil))
		if err != nil {
			t.Fatal(err)
		}
		for name, known := range values {
			for _, field := range slices.Sorted(maps.Keys(contract.Defs[name].Properties)) {
				value, ok := known[field]
				if !ok {
					t.Errorf("%s.%s is new: give this test a value for it", name, field)
				}
				if value == nil {
					continue
				}
				spec := specWith(nil, nil, nil)
				part := mapAny(spec[section[name]])
				part[field] = value
				spec[section[name]] = part
				got, err := submitted(spec)
				if err == nil && reflect.DeepEqual(got, plain) {
					t.Errorf("%s with capacity %v: %s is neither used nor refused", cluster["scheduler"], cluster["capacity"], field)
				}
			}
		}
	}
}
