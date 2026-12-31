package serve

import "github.com/MolCrafts/molq/protocol"

// gpuWatchdogDefaults are written into the normalized spec, so preview shows
// exactly how the allocation script will sample and judge.
var gpuWatchdogDefaults = map[string]any{
	"interval_seconds": 30, "grace_seconds": 600, "idle_below_percent": 5,
	"idle_seconds": 1800, "action": "record",
}

// normalizeWatchdog fills GPU watchdog defaults and rejects requests the
// allocation-internal sampler cannot represent exactly.
func normalizeWatchdog(execution, resources map[string]any) error {
	watchdog := mapValue(execution["watchdog"])
	if len(watchdog) == 0 {
		return nil
	}
	gpu := cloneMap(gpuWatchdogDefaults)
	for key, value := range mapValue(watchdog["gpu"]) {
		gpu[key] = value
	}
	execution["watchdog"] = map[string]any{"gpu": gpu}
	if nodes, ok := protocol.Int(resources["nodes"]); ok && nodes > 1 {
		// The sampler runs beside the batch script, on the first node only.
		return protocol.Fail("INVALID_INPUT", "GPU watchdog samples one node; request nodes 1", map[string]any{"nodes": nodes})
	}
	interval, _ := protocol.Int(gpu["interval_seconds"])
	if idle, _ := protocol.Int(gpu["idle_seconds"]); idle < interval {
		return protocol.Fail("INVALID_INPUT", "GPU watchdog idle_seconds must be at least interval_seconds", nil)
	}
	if gpu["action"] != "terminate" {
		return nil
	}
	owned := false
	for _, item := range anySlice(resources["accelerators"]) {
		switch mapValue(item)["kind"] {
		case "nvidia_mps":
			// A shared GPU's utilization includes other clients.
			return protocol.Fail("INVALID_INPUT", "GPU watchdog cannot terminate on an MPS share; use action record", nil)
		case "gpu":
			owned = true
		}
	}
	if !owned {
		// Without allocated GPUs the sampler would judge GPUs other jobs own.
		return protocol.Fail("INVALID_INPUT", "GPU watchdog terminate requires a gpu accelerator request; use action record", nil)
	}
	return nil
}
