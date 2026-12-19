package scheduler

import "testing"

func TestSlurmWatchdogRequiresOneExplicitNode(t *testing.T) {
	slurm := NewSlurm(script(), map[string]any{})
	for nodes, accepted := range map[any]bool{nil: false, 1: true} {
		resources := map[string]any{"tasks": 4}
		if nodes != nil {
			resources["nodes"] = nodes
		}
		spec := specWith(resources, nil, nil)
		mapAny(spec["execution"])["watchdog"] = map[string]any{"gpu": map[string]any{"action": "record"}}
		if err := slurm.Validate(spec); (err == nil) != accepted {
			t.Errorf("nodes=%v: err=%v", nodes, err)
		}
	}
}
