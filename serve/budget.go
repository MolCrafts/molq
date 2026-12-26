package serve

import (
	"encoding/json"
	"path"
	"strings"
	"time"

	"github.com/MolCrafts/molq/lifecycle"
	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/registry"
	"github.com/MolCrafts/molq/scheduler"
)

// demand is what one submission takes from the budgets of this machine.
type demand struct{ gpus, cpus int }

// budgets are the configured budgets; zero means no limit.
type budgets demand

func (l budgets) apply(need demand) bool {
	return (l.gpus > 0 && need.gpus > 0) || (l.cpus > 0 && need.cpus > 0)
}

// check rejects a request that could never start.
func (l budgets) check(need demand) error {
	for _, item := range []struct {
		key         string
		need, limit int
	}{{"gpu_budget", need.gpus, l.gpus}, {"cpu_budget", need.cpus, l.cpus}} {
		if item.limit > 0 && item.need > item.limit {
			return protocol.Fail("INVALID_INPUT", "The job asks for more than "+item.key+" allows",
				map[string]any{"setting": item.key, "budget": item.limit, "requested": item.need})
		}
	}
	return nil
}

// demandOf counts the GPUs and CPUs of a normalized spec over all its nodes and
// the array members that may run at the same time. An nvidia_mps request
// counts one GPU per node, whatever share of it is asked for.
func demandOf(spec map[string]any) demand {
	resources := mapValue(spec["resources"])
	count := func(value any, fallback int) int {
		if number, ok := protocol.Int(value); ok && number > 0 {
			return number
		}
		return fallback
	}
	nodes := count(resources["nodes"], 1)
	need := demand{cpus: count(resources["tasks"], nodes) * count(resources["cpus_per_task"], 1)}
	for _, raw := range anySlice(resources["accelerators"]) {
		item := mapValue(raw)
		quantity := count(item["quantity"], 1)
		switch {
		case item["kind"] == "nvidia_mps":
			need.gpus += nodes
		case item["scope"] == "total":
			need.gpus += quantity
		default:
			need.gpus += quantity * nodes
		}
	}
	if array := mapValue(mapValue(spec["scheduling"])["array"]); len(anySlice(array["indices"])) > 0 {
		members := len(anySlice(array["indices"]))
		members = min(members, count(array["max_concurrent"], members))
		need.gpus *= members
		need.cpus *= members
	}
	return need
}

// nextTurn decides what happens next, in submission order: a waiting submission
// starts, a machine opens for one, or a machine closes that nobody uses. A
// submission that lacks room keeps later ones from taking the resource it waits
// for, and nothing else: a CPU-only job may pass one waiting for a GPU. An open
// machine holds its whole capacity, and the jobs on it hold nothing. Clusters in
// unreachable failed a moment ago and wait for the next round.
func nextTurn(rows []registry.QueueEntry, machines []registry.Machine, budget budgets, now time.Time, unreachable map[string]bool) registry.Turn {
	var used demand
	open, pending, busy := map[string]bool{}, map[string]bool{}, map[string]bool{}
	machine := map[string]*registry.Machine{}
	for index := range machines {
		item := &machines[index]
		machine[item.ClusterID] = item
		if item.State != "" {
			need := machineDemand(item.Definition)
			used.gpus += need.gpus
			used.cpus += need.cpus
		}
	}
	for _, row := range rows {
		if row.State == registry.QueueWaiting {
			open[row.ID], pending[row.ClusterID] = true, true
			continue
		}
		used.gpus += row.GPUs
		used.cpus += row.CPUs
		open[row.ID] = row.State == registry.QueueStarting
		busy[row.ClusterID] = true
	}
	var short struct{ gpus, cpus bool }
	for _, row := range rows {
		if row.State != registry.QueueWaiting || dependsOnOpen(row, open) {
			continue
		}
		need, target := demand{gpus: row.GPUs, cpus: row.CPUs}, machine[row.ClusterID]
		if target != nil {
			need = machineDemand(target.Definition)
		}
		if budget.check(need) != nil {
			return registry.Turn{Start: row.ID} // The budget was lowered: starting it reports the error.
		}
		gpus, cpus := budget.gpus > 0 && need.gpus > 0, budget.cpus > 0 && need.cpus > 0
		if target == nil || target.State == "" {
			short.gpus = short.gpus || (gpus && (unreachable[row.ClusterID] || used.gpus+need.gpus > budget.gpus))
			short.cpus = short.cpus || (cpus && (unreachable[row.ClusterID] || used.cpus+need.cpus > budget.cpus))
		}
		if (gpus && short.gpus) || (cpus && short.cpus) || unreachable[row.ClusterID] {
			continue
		}
		switch {
		case target == nil || target.State == lifecycle.Open:
			return registry.Turn{Start: row.ID}
		case target.State == "":
			return registry.Turn{Machine: moved(target, lifecycle.Opening)}
		}
	}
	for index := range machines {
		item := &machines[index]
		if item.State == "" || item.State == closing || busy[item.ClusterID] || item.BusyUntil > now.Unix() {
			continue
		}
		need := machineDemand(item.Definition)
		wanted := item.State == lifecycle.Open && !unreachable[item.ClusterID] &&
			((short.gpus && need.gpus > 0) || (short.cpus && need.cpus > 0))
		if pending[item.ClusterID] && !wanted {
			continue
		}
		idle := defaultIdle
		if seconds, ok := protocol.Int(mapValue(item.Definition["lifecycle"])["idle_seconds"]); ok {
			idle = time.Duration(seconds) * time.Second
		}
		used := time.Unix(item.Since, 0)
		if item.LastEnd.After(used) {
			used = item.LastEnd
		}
		if wanted || item.State == lifecycle.Opening || now.Sub(used) >= idle {
			return registry.Turn{Machine: moved(item, closing)}
		}
	}
	return registry.Turn{}
}

func dependsOnOpen(row registry.QueueEntry, open map[string]bool) bool {
	record, err := readQueueRecord(row)
	if err != nil {
		return false
	}
	for _, id := range record.dependencies() {
		if open[id] {
			return true
		}
	}
	return false
}

// queuePrefix marks the native_id of a job that waited in molq's own queue.
const queuePrefix = "molq-"

// queueID returns the queue entry an ID belongs to, or "".
func queueID(id string) string {
	if !strings.HasPrefix(id, queuePrefix) {
		return ""
	}
	entry, _, _ := strings.Cut(id, "_")
	return entry
}

type nativeIdentity struct {
	ID          string `json:"id"`
	Incarnation string `json:"incarnation"`
}

// queueRecord is the part of a queue entry only serve reads.
type queueRecord struct {
	// Spec is kept until the Scheduler has the job.
	Spec   map[string]any             `json:"spec,omitempty"`
	Lookup scheduler.SubmissionLookup `json:"lookup"`
	// Natives maps the native_id callers hold to the Scheduler's own one.
	Natives map[string]nativeIdentity `json:"natives,omitempty"`
	// Outcome, EndedAt and Failure describe a job the Scheduler never had.
	Outcome string         `json:"outcome,omitempty"`
	EndedAt string         `json:"ended_at,omitempty"`
	Failure map[string]any `json:"failure,omitempty"`
	// Final is how the jobs of a machine ended. The machine closes and takes
	// their receipts along, so the queue keeps the answer.
	Final map[string]scheduler.Job `json:"final,omitempty"`
	// Lost marks a job without a process and without a receipt.
	Lost bool `json:"lost,omitempty"`
}

func readQueueRecord(row registry.QueueEntry) (queueRecord, error) {
	var record queueRecord
	err := json.Unmarshal(row.Record, &record)
	return record, err
}

func (r queueRecord) dependencies() []string {
	var out []string
	for _, edge := range anySlice(mapValue(r.Spec["scheduling"])["dependencies"]) {
		if id := queueID(stringField(mapValue(mapValue(edge)["ref"])["native_id"])); id != "" {
			out = append(out, id)
		}
	}
	return out
}

// accept records the Scheduler's identities. renamed keeps the IDs handed out
// while the job waited; otherwise callers see the native ones.
func (r *queueRecord) accept(id string, job scheduler.Job, renamed bool) {
	r.Natives = map[string]nativeIdentity{}
	members := job.Members
	if len(members) == 0 {
		members = []scheduler.Job{job}
	}
	for index, member := range members {
		public := member.NativeID
		if renamed {
			public = id
			if len(r.Lookup.Indices) > index {
				public = memberID(id, r.Lookup.Indices[index])
				if member.Workdir != nil {
					public = id + "_" + path.Base(*member.Workdir)
				}
			}
		}
		r.Natives[public] = nativeIdentity{ID: member.NativeID, Incarnation: member.Incarnation}
	}
	r.Spec, r.Failure = nil, nil
}

// finish ends a job the Scheduler never had.
func (r *queueRecord) finish(outcome string, failure map[string]any) {
	r.Spec, r.Outcome, r.EndedAt, r.Failure = nil, outcome, nowRFC3339(), failure
}

func (r queueRecord) ids(id string) []string {
	if len(r.Lookup.Indices) == 0 {
		return []string{id}
	}
	out := make([]string, 0, len(r.Lookup.Indices))
	for _, index := range r.Lookup.Indices {
		out = append(out, memberID(id, index))
	}
	return out
}

// jobs describes the entry while the Scheduler does not know it.
func (r queueRecord) jobs(row registry.QueueEntry, budget budgets) []scheduler.Job {
	submitted, name := r.Lookup.Since.UTC().Format(time.RFC3339Nano), r.Lookup.Name
	diagnostic := map[string]any{"gpus": row.GPUs, "cpus": row.CPUs}
	if budget.gpus > 0 {
		diagnostic["gpu_budget"] = budget.gpus
	}
	if budget.cpus > 0 {
		diagnostic["cpu_budget"] = budget.cpus
	}
	if r.Failure != nil {
		diagnostic["error"] = r.Failure
	}
	state, raw, source, reason := "queued", "MOLQ_"+strings.ToUpper(row.State), "queue", ""
	if row.State == registry.QueueEnded {
		state, raw, source, reason = r.Outcome, "MOLQ_NOT_STARTED", "accounting", r.Outcome
	}
	var out []scheduler.Job
	for index, id := range r.ids(row.ID) {
		directory := row.Directory
		if len(r.Lookup.Indices) > 0 {
			directory = memberDirectory(row.Directory, r.Lookup.Indices[index])
		}
		job := scheduler.Job{NativeID: id, Incarnation: id, State: state, RawState: raw, Source: source,
			FailureReason: reason, SubmittedAt: &submitted, Workdir: &directory, NativeDiagnostic: diagnostic}
		if name != "" {
			job.Name = &name
		}
		if r.EndedAt != "" {
			job.EndedAt = &r.EndedAt
		}
		out = append(out, job)
	}
	return out
}
