package serve

import (
	"cmp"
	"encoding/json"
	"path"
	"slices"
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

// held is what the unfinished jobs and the machines that are not closed take.
func held(rows []registry.Job, machines []registry.Machine) demand {
	var used demand
	for index := range machines {
		if machines[index].State != "" {
			need := machineDemand(&machines[index])
			used.gpus += need.gpus
			used.cpus += need.cpus
		}
	}
	for _, row := range rows {
		if row.State == registry.Starting || row.State == registry.Active {
			used.gpus += row.GPUs
			used.cpus += row.CPUs
		}
	}
	return used
}

// fits reports whether there is room for need next to what is used.
func (l budgets) fits(used, need demand) bool {
	return (l.gpus == 0 || need.gpus == 0 || used.gpus+need.gpus <= l.gpus) &&
		(l.cpus == 0 || need.cpus == 0 || used.cpus+need.cpus <= l.cpus)
}

// nextTurn decides what happens next, by scheduling.priority and then in submission order: a waiting submission
// starts, a machine opens for one, or a machine closes that nobody uses. A
// submission that lacks room keeps later ones from taking the resource it waits
// for, and nothing else: a CPU-only job may pass one waiting for a GPU. An open
// machine holds its whole capacity, and the jobs on it hold nothing. Machines in
// unreachable failed a moment ago and wait for the next round. Their jobs wait
// for them and not for room, so they hold nobody back.
func nextTurn(rows []registry.Job, machines []registry.Machine, budget budgets, now time.Time, unreachable map[string]bool) registry.Turn {
	used := held(rows, machines)
	open, pending, busy := map[string]bool{}, map[string]bool{}, map[string]bool{}
	machine := map[string]*registry.Machine{}
	for index := range machines {
		machine[machines[index].ID] = &machines[index]
	}
	for _, row := range rows {
		if row.State == registry.Waiting {
			open[row.ID], pending[row.Machine] = true, true
			if target := machine[row.Machine]; target != nil && row.Alone() && target.State == "" {
				if record, err := readJobRecord(row); err == nil && record.Machine != nil {
					target.Capacity, target.Image = record.Machine.Capacity, record.Machine.Image
				}
			}
			continue
		}
		busy[row.Machine] = true // Also with a finished job, whose output is still there.
		open[row.ID] = row.State == registry.Starting
	}
	var short struct{ gpus, cpus bool }
	for _, row := range byPriority(rows) {
		if row.State != registry.Waiting || dependsOnOpen(row, open) {
			continue
		}
		if unreachable[row.Machine] {
			continue
		}
		need, target := demand{gpus: row.GPUs, cpus: row.CPUs}, machine[row.Machine]
		if target != nil {
			need = machineDemand(target)
		}
		if budget.check(need) != nil {
			return registry.Turn{Start: row.ID} // The budget was lowered: starting it reports the error.
		}
		gpus, cpus := budget.gpus > 0 && need.gpus > 0, budget.cpus > 0 && need.cpus > 0
		if target == nil || target.State == "" {
			short.gpus = short.gpus || (gpus && used.gpus+need.gpus > budget.gpus)
			short.cpus = short.cpus || (cpus && used.cpus+need.cpus > budget.cpus)
		}
		if (gpus && short.gpus) || (cpus && short.cpus) {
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
		if item.State == "" || item.State == closing || busy[item.ID] || item.BusyUntil > now.Unix() {
			continue
		}
		need := machineDemand(item)
		wanted := item.State == lifecycle.Open && !unreachable[item.ID] &&
			((short.gpus && need.gpus > 0) || (short.cpus && need.cpus > 0))
		if pending[item.ID] && !wanted {
			continue
		}
		idle := defaultIdle
		if seconds, ok := protocol.Int(mapValue(item.Definition["lifecycle"])["idle_seconds"]); ok {
			idle = time.Duration(seconds) * time.Second
		}
		if item.ID != item.ClusterID {
			idle = 0 // Its only job is over.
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

// byPriority puts the rows with the highest priority first and keeps the order of equals.
func byPriority(rows []registry.Job) []registry.Job {
	priority := make(map[string]int, len(rows))
	for _, row := range rows {
		if row.State != registry.Waiting {
			continue
		}
		if record, err := readJobRecord(row); err == nil {
			priority[row.ID], _ = protocol.Int(mapValue(record.Spec["scheduling"])["priority"])
		}
	}
	rows = slices.Clone(rows)
	slices.SortStableFunc(rows, func(a, b registry.Job) int { return cmp.Compare(priority[b.ID], priority[a.ID]) })
	return rows
}

func dependsOnOpen(row registry.Job, open map[string]bool) bool {
	record, err := readJobRecord(row)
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

// jobRecord is the part of a job only serve reads.
type jobRecord struct {
	// Spec is kept until the Scheduler has the job.
	Spec   map[string]any             `json:"spec,omitempty"`
	Lookup scheduler.SubmissionLookup `json:"lookup"`
	// Machine describes the one that is opened for this job alone.
	Machine *jobMachine `json:"machine,omitempty"`
	// Fingerprint tells a repeated submission from another one with its key.
	Fingerprint string `json:"fingerprint,omitempty"`
	Revision    int    `json:"revision,omitempty"`
	// Result is what the submission returned.
	Result map[string]any `json:"result,omitempty"`
	// Natives maps the native_id callers hold to the Scheduler's own one.
	Natives map[string]nativeIdentity `json:"natives,omitempty"`
	// Outcome, EndedAt and Failure describe a job the Scheduler never had.
	Outcome string         `json:"outcome,omitempty"`
	EndedAt string         `json:"ended_at,omitempty"`
	Failure map[string]any `json:"failure,omitempty"`
	// Final is how the job and its members ended. This and Lookup are stored under
	// the names of their Go fields: a renamed field needs a schema version.
	Final map[string]scheduler.Job `json:"final,omitempty"`
	// Adrift marks a submission that is over with an unknown outcome.
	Adrift bool `json:"adrift,omitempty"`
	// Lost marks a job that is neither running nor known to have ended.
	Lost bool `json:"lost,omitempty"`
	// Left marks a job with files that stay where it ran until its row goes.
	Left bool `json:"left,omitempty"`
	// Saving is the time spent on output that could not be brought in so far.
	Saving registry.Effort `json:"saving,omitzero"`
}

// settled reports that a submission has its answer.
func (r jobRecord) settled() bool {
	return r.Result != nil || (r.Failure != nil && r.Failure["outcome"] != "unknown")
}

func readJobRecord(row registry.Job) (jobRecord, error) {
	var record jobRecord
	err := json.Unmarshal(row.Record, &record)
	return record, err
}

func (r jobRecord) dependencies() []string {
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
func (r *jobRecord) accept(id string, job scheduler.Job, renamed bool) {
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
	r.Outcome, r.EndedAt, r.Adrift = "", "", false // It may have been given up before.
}

// finish ends a job the Scheduler never had.
func (r *jobRecord) finish(outcome string, failure map[string]any) {
	r.Spec, r.Outcome, r.EndedAt, r.Failure = nil, outcome, nowRFC3339(), failure
}

func (r jobRecord) ids(id string) []string {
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
func (r jobRecord) jobs(row registry.Job, budget budgets) []scheduler.Job {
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
	if row.State == registry.Ended {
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
