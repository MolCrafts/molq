package scheduler

import (
	"maps"
	"slices"
	"strings"

	"github.com/MolCrafts/molq/protocol"
)

// queryChunk is how many jobs one native query asks for. One job of Slurm takes
// several KiB of JSON, and Transport bounds an answer to 1 MiB.
const queryChunk = 64

func oversized(err error) bool {
	failure, ok := err.(*protocol.Error)
	return ok && failure.Kind == "PARTIAL_FAILURE"
}

// inChunks asks about many jobs, size at a time and fewer where an answer is
// too large. It returns what is known together with the first error; a target
// that answered nothing is not asked again.
func inChunks(ids []string, size int, ask func([]string) (map[string]Job, error)) (map[string]Job, error) {
	jobs := map[string]Job{}
	var first error
	for len(ids) > 0 {
		size = min(size, len(ids))
		found, err := ask(ids[:size])
		if oversized(err) && size > 1 {
			size /= 2
			continue
		}
		ids = ids[size:]
		maps.Copy(jobs, found)
		if err == nil {
			continue
		}
		if first == nil {
			first = err
		}
		if len(found) == 0 && !oversized(err) {
			break
		}
	}
	return jobs, first
}

// lacking returns the IDs that jobs does not have.
func lacking(ids []string, jobs map[string]Job) []string {
	var missing []string
	for _, id := range ids {
		if _, ok := jobs[id]; !ok {
			missing = append(missing, id)
		}
	}
	return missing
}

// explained returns the line of a native command's errors that names one job.
func explained(stderr, id string) string {
	for line := range strings.Lines(stderr) {
		words := strings.FieldsFunc(line, func(r rune) bool { return strings.ContainsRune(" \t\r\n<>:,", r) })
		if slices.Contains(words, id) {
			return strings.ToLower(line)
		}
	}
	return ""
}

// unfinished returns the jobs that a listing of the live queue is about.
func unfinished(jobs map[string]Job) []Job {
	out := make([]Job, 0, len(jobs))
	for _, id := range slices.Sorted(maps.Keys(jobs)) {
		if !Terminal(jobs[id].State) {
			out = append(out, jobs[id])
		}
	}
	return out
}

// layout checks the units of a job against the CPUs it asks for. A job that names
// no tasks has one, which several units cannot share out among themselves.
func layout(spec map[string]any) error {
	resources := mapAny(spec["resources"])
	tasks, named := protocol.Int(resources["tasks"])
	if !named {
		tasks = 1
	}
	cpus := defaultInt(resources["cpus_per_task"], 1)
	units := anySlice(mapAny(spec["execution"])["units"])
	if len(units) > 1 && !named {
		return protocol.Fail("RESOURCE_REQUEST_INVALID", "Multi-unit batch execution requires an explicit task budget", nil)
	}
	for _, item := range units {
		unit := mapAny(item)
		launch, placement := mapAny(unit["launch"]), mapAny(unit["placement"])
		if defaultInt(placement["cpus_per_task"], 1) > cpus {
			return protocol.Fail("EXECUTION_RESOURCE_CONFLICT", "Placement exceeds CPUs per allocation task", nil)
		}
		if defaultInt(launch["ranks"], 1) > tasks || defaultInt(launch["threads"], 1) > cpus {
			return protocol.Fail("EXECUTION_RESOURCE_CONFLICT", "MPI launch exceeds the allocation layout", nil)
		}
	}
	return nil
}
