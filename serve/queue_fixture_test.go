package serve

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"

	"github.com/MolCrafts/molq/protocol"
)

// queueFixture is an external Scheduler whose jobs are files named after their
// ID: "R" (running) or "D" (ended), then the run directory. Every Cluster and
// serve process of a test shares them.
func queueFixture(state string) {
	reader := bufio.NewReader(os.Stdin)
	read := func(id string) map[string]any {
		body, err := os.ReadFile(filepath.Join(state, id))
		if err != nil || len(body) == 0 {
			return nil
		}
		job := map[string]any{"native_id": id, "incarnation": "uid-" + id, "state": "running", "source": "queue",
			"raw_state": "JOB_STATE_RUNNING", "workdir": string(body[1:])}
		if body[0] == 'D' {
			job["state"], job["raw_state"] = "succeeded", "JOB_STATE_ENDED"
		}
		return job
	}
	all := func(cluster string) []any {
		jobs := []any{}
		entries, _ := os.ReadDir(state)
		for _, entry := range entries {
			if job := read(entry.Name()); job != nil && (cluster == "" || filepath.Ext(entry.Name()) == "."+cluster) {
				jobs = append(jobs, job)
			}
		}
		return jobs
	}
	cluster := ""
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
			cluster = stringField(mapValue(request.Params["config"])["cluster"])
			result = map[string]any{"name": "fixture", "molq_version": "0.9.0", "contract_sha256": protocol.Current().SHA256()}
		case "scheduler.submit":
			directory := request.Params["directory"].(string)
			id := "job-" + filepath.Base(directory) + "." + cluster
			_ = os.WriteFile(filepath.Join(state, id), []byte("R"+directory), 0o600)
			result = map[string]any{"job": read(id)}
		case "scheduler.recover_submission":
			var found any
			for _, job := range all("") {
				if mapValue(job)["workdir"] == request.Params["directory"] {
					found = job
				}
			}
			result = map[string]any{"job": found}
		case "scheduler.query_many":
			jobs := map[string]any{}
			for _, id := range request.Params["ids"].([]any) {
				if job := read(id.(string)); job != nil {
					jobs[id.(string)] = job
				}
			}
			result = map[string]any{"jobs": jobs}
		case "scheduler.list":
			result = map[string]any{"jobs": all(cluster)}
		case "scheduler.cancel":
			job := request.Params["job"].(map[string]any)
			body, _ := os.ReadFile(filepath.Join(state, job["native_id"].(string)))
			_ = os.WriteFile(filepath.Join(state, job["native_id"].(string)), append([]byte("D"), body[1:]...), 0o600)
			result = map[string]any{"result": map[string]any{"outcome": "accepted"}}
		case "scheduler.connect":
			result = map[string]any{"connection": map[string]any{"host": "node"}}
		}
		encoded, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": request.ID, "result": result})
		os.Stdout.Write(append(encoded, '\n'))
	}
}
