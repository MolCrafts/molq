package scheduler

import (
	"context"
	"maps"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/MolCrafts/molq/protocol"
)

var slurmFailureReasons = map[string]string{
	"OUT_OF_MEMORY": "out_of_memory", "NODE_FAIL": "node_failure", "PREEMPTED": "preempted",
	"TIMEOUT": "timeout", "CANCELLED": "cancelled", "BOOT_FAIL": "boot_failure",
	"DEADLINE": "deadline", "FAILED": "failed",
}

func arrayIndices(spec map[string]any) ([]int, error) {
	array := mapAny(mapAny(spec["scheduling"])["array"])
	if len(array) == 0 {
		return nil, nil
	}
	var indices []int
	for _, value := range anySlice(array["indices"]) {
		index, ok := protocol.Int(value)
		if !ok || index < 0 {
			return nil, protocol.Fail("INVALID_INPUT", "Invalid array index", nil)
		}
		indices = append(indices, index)
	}
	if max, ok := protocol.Int(array["max_concurrent"]); ok && max > len(indices) {
		return nil, protocol.Fail("INVALID_INPUT", "Array concurrency exceeds its element count", nil)
	}
	sort.Ints(indices)
	return indices, nil
}

func arrayOption(spec map[string]any, indices []int) string {
	values := make([]string, len(indices))
	for i, index := range indices {
		values[i] = strconv.Itoa(index)
	}
	value := strings.Join(values, ",")
	if max, ok := protocol.Int(mapAny(mapAny(spec["scheduling"])["array"])["max_concurrent"]); ok {
		value += "%" + strconv.Itoa(max)
	}
	return value
}

func slurmIdentity(row map[string]any, source, identity string) (string, string, error) {
	parent, index := slurmNumber(row["array_job_id"]), slurmNumber(row["array_task_id"])
	if source == "accounting" {
		array := mapAny(row["array"])
		parent, index = slurmNumber(array["job_id"]), slurmNumber(array["task_id"])
	}
	if parent == nil || *parent == 0 {
		return identity, "", nil
	}
	if *parent < 0 || index == nil || *index < 0 {
		return "", "", protocol.Fail("SCHEDULER_UNAVAILABLE", "Slurm did not resolve array element identity", nil)
	}
	return strconv.Itoa(*parent) + "_" + strconv.Itoa(*index), strconv.Itoa(*index), nil
}

func elementIDs(parent string, indices []int) []string {
	ids := make([]string, len(indices))
	for i, index := range indices {
		ids[i] = parent + "_" + strconv.Itoa(index)
	}
	return ids
}

func (s *Slurm) acceptedArray(ctx context.Context, parent string, indices []int) (Job, error) {
	ids := elementIDs(parent, indices)
	for range 4 {
		jobs, err := s.QueryMany(ctx, ids, "")
		members := make([]Job, 0, len(ids))
		for _, id := range ids {
			if job := jobs[id]; job.Incarnation != "" {
				members = append(members, job)
			}
		}
		if len(members) == len(ids) {
			return Job{NativeID: parent, Members: members}, nil
		}
		if err != nil {
			break
		}
		select {
		case <-ctx.Done():
			return Job{}, submissionUnknown(parent)
		case <-time.After(50 * time.Millisecond):
		}
	}
	return Job{}, submissionUnknown(parent)
}

func slurmParallel(plan map[string]any) bool {
	if plan["kind"] == "parallel" {
		return true
	}
	for _, child := range anySlice(plan["children"]) {
		if slurmParallel(mapAny(child)) {
			return true
		}
	}
	return false
}

func (s *Slurm) launchIsolated(unit map[string]any, payload string, memory int64) (string, error) {
	launch, placement := mapAny(unit["launch"]), mapAny(unit["placement"])
	ranks, cpus := 1, 1
	if launch["kind"] == "mpi" {
		ranks, _ = protocol.Int(launch["ranks"])
		if threads, ok := protocol.Int(launch["threads"]); ok {
			cpus = threads
		}
	} else if threads, ok := protocol.Int(placement["cpus_per_task"]); ok {
		cpus = threads
	}
	return "srun --exclusive --exact --nodes=1 --cpu-bind=threads --gres=none --ntasks=" + strconv.Itoa(ranks) +
		" --cpus-per-task=" + strconv.Itoa(cpus) + " --mem-per-cpu=" + strconv.FormatInt(memory, 10) + "M " + payload, nil
}

// maxListedElements bounds the elements of one waiting array that are listed.
const maxListedElements = 100_000

// arrayGroup is the array elements that one native record stands for, like
// "0,2-8:2" in a waiting array.
type arrayGroup []struct{ first, last, step int }

func parseArrayGroup(expression string) (arrayGroup, error) {
	bad := protocol.Fail("SCHEDULER_UNAVAILABLE", "Invalid Slurm array index group", map[string]any{"group": expression[:min(len(expression), 512)]})
	expression, _, _ = strings.Cut(expression, "%")
	var group arrayGroup
	for _, span := range strings.Split(strings.Trim(expression, "[]"), ",") {
		rangeText, stepText, hasStep := strings.Cut(span, ":")
		firstText, lastText, interval := strings.Cut(rangeText, "-")
		if !hasStep {
			stepText = "1"
		}
		if !interval {
			lastText = firstText
		}
		first, err := strconv.ParseUint(firstText, 10, 31)
		last, lastErr := strconv.ParseUint(lastText, 10, 31)
		step, stepErr := strconv.ParseUint(stepText, 10, 31)
		if err != nil || lastErr != nil || stepErr != nil || step == 0 || last < first {
			return nil, bad
		}
		group = append(group, struct{ first, last, step int }{int(first), int(last), int(step)})
	}
	return group, nil
}

// all returns every element of the group.
func (g arrayGroup) all() ([]int, error) {
	var out []int
	for _, span := range g {
		if len(out)+(span.last-span.first)/span.step >= maxListedElements {
			return nil, protocol.Fail("PARTIAL_FAILURE", "A Slurm array has too many waiting elements to list", nil)
		}
		for index := span.first; index <= span.last; index += span.step {
			out = append(out, index)
		}
	}
	return out, nil
}

// among returns the given elements that belong to the group.
func (g arrayGroup) among(indices []int) []int {
	var out []int
	for _, index := range indices {
		for _, span := range g {
			if index >= span.first && index <= span.last && (index-span.first)%span.step == 0 {
				out = append(out, index)
				break
			}
		}
	}
	return out
}

// elements picks the elements to report of an array that is one native record.
type elements func(parent string, group arrayGroup) ([]int, error)

func everyElement(_ string, group arrayGroup) ([]int, error) { return group.all() }

// askedElements picks the elements that ids name.
func askedElements(ids []string) elements {
	return func(parent string, group arrayGroup) ([]int, error) {
		var indices []int
		for _, id := range ids {
			if array, text, ok := strings.Cut(id, "_"); ok && array == parent {
				if index, err := strconv.Atoi(text); err == nil {
					indices = append(indices, index)
				}
			}
		}
		return group.among(indices), nil
	}
}

// slurmJobs reads one native record. Slurm 25.05 JSON can retain grouped pending
// tasks even with --array; such a record becomes one job per element.
func slurmJobs(row map[string]any, source string, pick elements) ([]Job, error) {
	group, parentKey, key, field := row, "array_job_id", "array_task_id", "array_task_string"
	if source == "accounting" {
		group, parentKey, key, field = mapAny(row["array"]), "job_id", "task_id", "task"
	}
	expression := stringField(group[field])
	if expression == "" || slurmNumber(group[key]) != nil {
		job, err := slurmJob(row, source)
		if err != nil {
			return nil, err
		}
		return []Job{job}, nil
	}
	spans, err := parseArrayGroup(expression)
	if err != nil {
		return nil, err
	}
	parent := ""
	if number := slurmNumber(group[parentKey]); number != nil {
		parent = strconv.Itoa(*number)
	}
	indices, err := pick(parent, spans)
	if err != nil {
		return nil, err
	}
	jobs := make([]Job, 0, len(indices))
	for _, index := range indices {
		member := maps.Clone(row)
		if source == "accounting" {
			array := maps.Clone(group)
			array[key] = index
			member["array"] = array
		} else {
			member[key] = index
		}
		job, err := slurmJob(member, source)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, job)
	}
	return jobs, nil
}

func slurmStepMemory(resources map[string]any) (int64, error) {
	text, err := memoryMiB(resources)
	if err != nil {
		return 0, err
	}
	memory, _ := strconv.ParseInt(text, 10, 64)
	tasks, _ := protocol.Int(resources["tasks"])
	cpus := defaultInt(resources["cpus_per_task"], 1)
	if tasks <= 0 || cpus <= 0 || memory/int64(tasks)/int64(cpus) < 1 {
		return 0, unsupported("Parallel Slurm steps require explicit memory of at least 1 MiB per allocated CPU")
	}
	return memory / int64(tasks) / int64(cpus), nil
}

// slurmDiagnostic retains native reason and exit details without treating a
// pending reason or transition flag as a terminal failure.
func slurmDiagnostic(row map[string]any, source string) map[string]any {
	out := map[string]any{}
	if source == "queue" {
		if reason := row["state_reason"]; nonempty(reason) {
			out["reason"] = reason
		}
	} else if reason := mapAny(row["state"])["reason"]; nonempty(reason) {
		out["reason"] = reason
	}
	for _, key := range []string{"state_description", "exit_code", "derived_exit_code", "failed_node", "system_comment", "admin_comment", "restart_cnt"} {
		if value := row[key]; nonempty(value) {
			out[key] = value
		}
	}
	var failures []map[string]any
	for _, value := range anySlice(row["steps"]) {
		step := mapAny(value)
		state := firstString(step["state"])
		if slurmFailureReasons[state] == "" {
			continue
		}
		failures = append(failures, map[string]any{"id": mapAny(step["step"])["id"], "state": step["state"], "exit_code": step["exit_code"]})
	}
	if len(failures) != 0 {
		out["failed_steps"] = failures
	}
	return out
}

func slurmFailureReason(token string, row map[string]any) string {
	if token == "FAILED" {
		for _, value := range anySlice(row["steps"]) {
			step := mapAny(value)
			if firstString(step["state"]) == "OUT_OF_MEMORY" {
				return "out_of_memory"
			}
		}
	}
	return slurmFailureReasons[token]
}
