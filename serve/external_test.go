package serve

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/MolCrafts/molq/protocol"
)

// externalFixture is a minimal external Scheduler process for serve tests.
func externalFixture() {
	reader := bufio.NewReader(os.Stdin)
	submitted := map[string]map[string]any{}
	for {
		line, err := reader.ReadBytes('\n')
		if err != nil {
			return
		}
		var request struct {
			ID     any            `json:"id"`
			Method string         `json:"method"`
			Params map[string]any `json:"params"`
		}
		if json.Unmarshal(line, &request) != nil {
			return
		}
		var result any = map[string]any{}
		switch request.Method {
		case "scheduler.hello":
			result = map[string]any{"name": "fixture", "molq_version": "0.9.0", "contract_sha256": protocol.Current().SHA256()}
		case "scheduler.render":
			result = map[string]any{"text": `{"Name": "molq-run"}` + "\n" + request.Params["allocation_script"].(string)}
		case "scheduler.submit":
			directory := request.Params["directory"].(string)
			job := map[string]any{"native_id": "lv-1", "incarnation": "uid-1", "state": "queued", "source": "queue",
				"raw_state": "JOB_STATE_PENDING", "workdir": directory, "name": request.Params["request_key"]}
			submitted["lv-1"] = job
			result = map[string]any{"job": job}
		case "scheduler.query_many":
			jobs := map[string]any{}
			for _, id := range request.Params["ids"].([]any) {
				if job, ok := submitted[id.(string)]; ok {
					jobs[id.(string)] = job
				}
			}
			result = map[string]any{"jobs": jobs}
		case "scheduler.cancel":
			job := request.Params["job"].(map[string]any)
			submitted[job["native_id"].(string)]["state"] = "cancelled"
			result = map[string]any{"result": map[string]any{"outcome": "accepted"}}
		case "scheduler.connect":
			result = map[string]any{"connection": map[string]any{"host": "lv-1.lavas.internal", "proxy_jump": "gateway.lavas"}}
		}
		encoded, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": request.ID, "result": result})
		os.Stdout.Write(append(encoded, '\n'))
	}
}

func TestExternalClusterThroughPublicRPC(t *testing.T) {
	service, err := Open(filepath.Join(t.TempDir(), "registry.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	definition := map[string]any{
		"name": "lavas", "scheduler": "external", "transport": map[string]any{"kind": "none"},
		"external": map[string]any{"command": []any{os.Args[0], "external-scheduler-fixture"}, "name": "fixture",
			"timeout_seconds": 10, "max_concurrency": 2, "config": map[string]any{"opaque": true}},
	}
	if _, err := service.Call("clusters.register", definition); err != nil {
		t.Fatal(err)
	}
	image := "harbor.example/wise/compute@sha256:" + strings.Repeat("a", 64)
	spec := map[string]any{"execution": map[string]any{
		"units": []any{map[string]any{"id": "main", "command": map[string]any{"kind": "argv", "argv": []any{"python", "-V"}}}},
		"container": map[string]any{"image": image, "env": map[string]any{"OMP_NUM_THREADS": "1"}, "workdir": "/work",
			"mounts": []any{map[string]any{"source": "/shared/agent/out", "target": "/inputs", "read_only": true}}},
	}}
	preview, err := service.Call("jobs.preview", map[string]any{"cluster": "lavas", "spec": spec, "project_root": "/shared/project"})
	if err != nil {
		t.Fatal(err)
	}
	script := preview.(map[string]any)["script"].(string)
	if !strings.HasPrefix(script, `{"Name": "molq-run"}`) || !strings.Contains(script, "'python' '-V'") {
		t.Fatalf("preview script = %q", script)
	}
	if _, err := os.Stat("/shared/project/.molq"); err == nil {
		t.Fatal("preview performed target I/O")
	}
	submitted, err := service.Call("jobs.submit", map[string]any{"cluster": "lavas", "spec": spec, "project_root": "/shared/project", "request_key": "k1"})
	if err != nil {
		t.Fatal(err)
	}
	ref := submitted.(map[string]any)["ref"].(map[string]any)
	if ref["native_id"] != "lv-1" || ref["project_root"] != "/shared/project" || ref["run_id"] == nil {
		t.Fatalf("ref = %#v", ref)
	}
	replayed, err := service.Call("jobs.submit", map[string]any{"cluster": "lavas", "spec": spec, "project_root": "/shared/project", "request_key": "k1"})
	if err != nil || replayed.(map[string]any)["ref"].(map[string]any)["run_id"] != ref["run_id"] {
		t.Fatalf("replay = %#v, %v", replayed, err)
	}
	observed, err := service.Call("jobs.get", map[string]any{"ref": ref, "consistency": "live"})
	if err != nil {
		t.Fatal(err)
	}
	if snapshot := observed.(map[string]any)["snapshots"].([]map[string]any)[0]; snapshot["raw_state"] != "JOB_STATE_PENDING" {
		t.Fatalf("snapshot = %#v", snapshot)
	}
	connected, err := service.Call("jobs.connect", map[string]any{"ref": ref})
	if err != nil {
		t.Fatal(err)
	}
	if connection := connected.(map[string]any)["connection"].(map[string]any); connection["host"] != "lv-1.lavas.internal" || connection["proxy_jump"] != "gateway.lavas" {
		t.Fatalf("connect = %#v", connected)
	}
	cancelled, err := service.Call("jobs.cancel", map[string]any{"ref": ref})
	if err != nil || cancelled.(map[string]any)["outcome"] != "accepted" {
		t.Fatalf("cancel = %#v, %v", cancelled, err)
	}
	_, err = service.Call("jobs.connect", map[string]any{"ref": ref})
	if item, ok := err.(*protocol.Error); !ok || item.Kind != "INVALID_INPUT" {
		t.Fatalf("connect to finished job = %v", err)
	}
	_, err = service.Call("logs.read", map[string]any{"ref": ref})
	if item, ok := err.(*protocol.Error); !ok || item.Kind != "TRANSPORT_UNAVAILABLE" {
		t.Fatalf("logs.read on transport none = %v", err)
	}
	_, err = service.Call("files.transfer", map[string]any{"sources": []any{map[string]any{"path": t.TempDir()}}, "destination": map[string]any{"cluster": "lavas", "path": "/shared/x"}})
	if item, ok := err.(*protocol.Error); !ok || item.Kind != "TRANSPORT_UNAVAILABLE" {
		t.Fatalf("transfer to transport none = %v", err)
	}
	spec["execution"].(map[string]any)["container"] = map[string]any{"image": "harbor.example/wise/compute:latest"}
	_, err = service.Call("jobs.validate", map[string]any{"cluster": "lavas", "spec": spec})
	if item, ok := err.(*protocol.Error); !ok || item.Kind != "INVALID_INPUT" {
		t.Fatalf("tag reference = %v", err)
	}
	spec["execution"].(map[string]any)["container"] = map[string]any{"image": image, "mounts": []any{map[string]any{"source": "relative", "target": "/x"}}}
	_, err = service.Call("jobs.validate", map[string]any{"cluster": "lavas", "spec": spec})
	if item, ok := err.(*protocol.Error); !ok || item.Kind != "INVALID_INPUT" {
		t.Fatalf("relative mount source = %v", err)
	}
	_, err = service.Call("clusters.register", map[string]any{"name": "bad", "scheduler": "slurm", "external": definition["external"]})
	if item, ok := err.(*protocol.Error); !ok || item.Kind != "INVALID_INPUT" {
		t.Fatalf("external block on slurm = %v", err)
	}
	_, err = service.Call("clusters.register", map[string]any{"name": "bad", "scheduler": "external"})
	if item, ok := err.(*protocol.Error); !ok || item.Kind != "INVALID_INPUT" {
		t.Fatalf("external without binding = %v", err)
	}
	// Without a Transport the cluster would silently default to local I/O.
	_, err = service.Call("clusters.register", map[string]any{"name": "bad", "scheduler": "external", "external": definition["external"]})
	if item, ok := err.(*protocol.Error); !ok || item.Kind != "INVALID_INPUT" {
		t.Fatalf("external without explicit transport = %v", err)
	}
	// A built-in Scheduler submits through its Transport; none would fail every call.
	_, err = service.Call("clusters.register", map[string]any{"name": "bad", "scheduler": "slurm", "transport": map[string]any{"kind": "none"}})
	if item, ok := err.(*protocol.Error); !ok || item.Kind != "INVALID_INPUT" {
		t.Fatalf("built-in Scheduler with transport none = %v", err)
	}
}
