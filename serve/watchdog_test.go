package serve

import (
	"reflect"
	"testing"
)

func watchdogSpec(gpu map[string]any, resources map[string]any) map[string]any {
	spec := argvSpec()
	mapValue(spec["execution"])["watchdog"] = map[string]any{"gpu": gpu}
	if resources != nil {
		spec["resources"] = resources
	}
	return spec
}

func gpus(kind string) map[string]any {
	return map[string]any{"accelerators": []any{map[string]any{"kind": kind, "quantity": 1, "scope": "per_node"}}}
}

func TestWatchdogDefaultsAreExplicit(t *testing.T) {
	spec, err := Normalize(watchdogSpec(map[string]any{"action": "terminate"}, gpus("gpu")), nil)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"gpu": map[string]any{
		"interval_seconds": 30, "grace_seconds": 600, "idle_below_percent": 5, "idle_seconds": 1800, "action": "terminate",
	}}
	if got := mapValue(spec["execution"])["watchdog"]; !reflect.DeepEqual(got, want) {
		t.Fatalf("watchdog = %v", got)
	}
}

func TestWatchdogRejectsWhatItCannotRepresent(t *testing.T) {
	for name, spec := range map[string]map[string]any{
		"several nodes":          watchdogSpec(map[string]any{}, map[string]any{"nodes": 2}),
		"idle below interval":    watchdogSpec(map[string]any{"interval_seconds": 60, "idle_seconds": 30}, nil),
		"terminate on MPS":       watchdogSpec(map[string]any{"action": "terminate"}, gpus("nvidia_mps")),
		"terminate without GPUs": watchdogSpec(map[string]any{"action": "terminate"}, nil),
		"zero threshold":         watchdogSpec(map[string]any{"idle_below_percent": 0}, nil),
	} {
		if _, err := Normalize(spec, nil); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	for name, spec := range map[string]map[string]any{
		"record on MPS":       watchdogSpec(map[string]any{"action": "record"}, gpus("nvidia_mps")),
		"record without GPUs": watchdogSpec(map[string]any{}, nil),
	} {
		if _, err := Normalize(spec, nil); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}
