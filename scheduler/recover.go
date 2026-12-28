package scheduler

import (
	"context"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/MolCrafts/molq/protocol"
)

// SubmissionLookup identifies one previously dispatched submission.
type SubmissionLookup struct {
	Directory string
	NativeID  string
	Name      string
	Since     time.Time
	Indices   []int
}

func submissionUnknown(id string) error {
	return protocol.FailOutcome("OUTCOME_UNKNOWN", "Native submission evidence is incomplete or ambiguous", "unknown", map[string]any{"native_id": id})
}

// submissionAbsent says that the Scheduler answered and has no such job. Only
// this ends the search for one; a target out of reach says nothing.
func submissionAbsent(id string) error {
	return protocol.FailOutcome("OUTCOME_UNKNOWN", "The Scheduler has no job of this submission", "unknown", map[string]any{"native_id": id, "reason": "absent"})
}

// Absent reports that RecoverSubmission searched and found nothing.
func Absent(err error) bool {
	failure, ok := err.(*protocol.Error)
	return ok && failure.Kind == "OUTCOME_UNKNOWN" && failure.Context["reason"] == "absent"
}

func (s *Shell) RecoverSubmission(ctx context.Context, lookup SubmissionLookup) (Job, error) {
	project, id := RunLocation(lookup.Directory)
	if project == "" || (lookup.NativeID != "" && lookup.NativeID != id) {
		return Job{}, submissionUnknown(lookup.NativeID)
	}
	jobs, err := s.QueryMany(ctx, []string{id}, project)
	if err != nil {
		return Job{}, err
	}
	if job, ok := jobs[id]; ok {
		return job, nil
	}
	return Job{}, submissionAbsent(id)
}

func (p *PBS) RecoverSubmission(ctx context.Context, lookup SubmissionLookup) (Job, error) {
	return recoverListed(ctx, lookup, p.QueryMany, func() ([]string, error) { return p.own(ctx, true) })
}

func (l *LSF) RecoverSubmission(ctx context.Context, lookup SubmissionLookup) (Job, error) {
	return recoverListed(ctx, lookup, l.QueryMany, func() ([]string, error) { return l.own(ctx, true) })
}

// recoverListed finds the job of a submission by its ID, or else among all the
// jobs of this user: its run directory belongs to no other.
func recoverListed(ctx context.Context, lookup SubmissionLookup, query func(context.Context, []string, string) (map[string]Job, error), own func() ([]string, error)) (Job, error) {
	ids := []string{lookup.NativeID}
	if lookup.NativeID == "" {
		var err error
		if ids, err = own(); err != nil {
			return Job{}, err
		}
	}
	jobs, err := query(ctx, ids, "")
	var found []Job
	for _, job := range jobs {
		if job.Workdir != nil && *job.Workdir == lookup.Directory && job.Incarnation != "" {
			found = append(found, job)
		}
	}
	switch {
	case len(found) == 1:
		return found[0], nil
	case err != nil:
		return Job{}, err
	case len(found) > 1 || (lookup.NativeID != "" && len(jobs) > 0):
		return Job{}, submissionUnknown(lookup.NativeID)
	}
	return Job{}, submissionAbsent(lookup.NativeID)
}

func (s *Slurm) RecoverSubmission(ctx context.Context, lookup SubmissionLookup) (Job, error) {
	if lookup.NativeID != "" {
		return s.recoverKnown(ctx, lookup)
	}
	name := lookup.Name
	if name == "" {
		name = "job.sh"
	}
	live, err := s.mine(ctx, "--states=all", "--name="+name)
	if err != nil {
		return Job{}, err
	}
	start := lookup.Since.Add(-time.Minute).UTC().Format("2006-01-02T15:04:05")
	sacct := func(form ...string) (string, error) {
		argv := slices.Concat([]string{"sacct", "--allocations"}, form, []string{"--duplicates", "--starttime=" + start, "--name=" + name})
		return s.nativeWithLabel(ctx, []string{"sh", "-c", "exec env TZ=UTC " + joinStrings(argv) + ` --user="$(id -un)"`}, "sacct", false, nil, false)
	}
	var history []Job
	text, err := sacct("--json")
	if oversized(err) {
		// Many jobs have this name: list their IDs, and then ask in parts.
		if text, err = sacct("--noheader", "--parsable2", "--format=JobID"); err == nil {
			single, grouped, problem := listedIDs(text)
			var jobs map[string]Job
			if jobs, err = s.History(ctx, slices.Compact(slices.Sorted(slices.Values(slices.Concat(single, grouped))))); err == nil {
				err = problem
			}
			history = slices.Collect(maps.Values(jobs))
		}
	} else if err == nil {
		history, err = parseSlurmJobs(text, "accounting", func(_ string, group arrayGroup) ([]int, error) { return group.among(lookup.Indices), nil })
	}
	if err != nil && !accountingOff(err) {
		return Job{}, err
	}
	found := map[string]Job{}
	for _, job := range slices.Concat(history, live) {
		if !matchesSubmissionJob(job, lookup) {
			continue
		}
		if prev, ok := found[job.NativeID]; ok && prev.Incarnation != job.Incarnation {
			return Job{}, submissionUnknown("")
		}
		found[job.NativeID] = job
	}
	if len(found) == 0 {
		return Job{}, submissionAbsent("")
	}
	return submittedJob(found, lookup)
}

// recoverKnown checks the job a submission named before its answer was lost.
func (s *Slurm) recoverKnown(ctx context.Context, lookup SubmissionLookup) (Job, error) {
	if len(lookup.Indices) > 0 {
		job, err := s.acceptedArray(ctx, lookup.NativeID, lookup.Indices)
		if err != nil {
			jobs, queryErr := s.QueryMany(ctx, elementIDs(lookup.NativeID, lookup.Indices), "")
			if queryErr == nil && len(jobs) == 0 {
				err = submissionAbsent(lookup.NativeID)
			}
		}
		if err == nil && !matchingSubmission(job.Members, lookup) {
			err = submissionUnknown(lookup.NativeID)
		}
		return job, err
	}
	jobs, err := s.QueryMany(ctx, []string{lookup.NativeID}, "")
	job, ok := jobs[lookup.NativeID]
	switch {
	case !ok && err != nil:
		return Job{}, err
	case !ok:
		return Job{}, submissionAbsent(lookup.NativeID)
	case !matchingSubmission([]Job{job}, lookup):
		return Job{}, submissionUnknown(lookup.NativeID)
	}
	return job, nil
}

// submittedJob returns the one job, or the complete array, among the matches.
func submittedJob(found map[string]Job, lookup SubmissionLookup) (Job, error) {
	if len(lookup.Indices) == 0 {
		if len(found) == 1 {
			for _, job := range found {
				return job, nil
			}
		}
		return Job{}, submissionUnknown("")
	}
	if len(found) != len(lookup.Indices) {
		return Job{}, submissionUnknown("")
	}
	var parent string
	for id := range found {
		current, _, _ := strings.Cut(id, "_")
		if parent != "" && parent != current {
			return Job{}, submissionUnknown("")
		}
		parent = current
	}
	members := make([]Job, 0, len(found))
	for _, index := range lookup.Indices {
		if member, ok := found[parent+"_"+strconv.Itoa(index)]; ok {
			members = append(members, member)
		}
	}
	if !matchingSubmission(members, lookup) {
		return Job{}, submissionUnknown("")
	}
	return Job{NativeID: parent, Members: members}, nil
}

func matchingSubmission(jobs []Job, lookup SubmissionLookup) bool {
	if len(jobs) != max(1, len(lookup.Indices)) {
		return false
	}
	for _, job := range jobs {
		if !matchesSubmissionJob(job, lookup) {
			return false
		}
	}
	return true
}

func matchesSubmissionJob(job Job, lookup SubmissionLookup) bool {
	if job.Workdir == nil || job.SubmittedAt == nil || job.Incarnation == "" {
		return false
	}
	submitted, err := time.Parse(time.RFC3339, *job.SubmittedAt)
	if err != nil || submitted.Before(lookup.Since.Add(-time.Minute)) {
		return false
	}
	_, index, array := strings.Cut(job.NativeID, "_")
	if len(lookup.Indices) == 0 {
		return !array && *job.Workdir == lookup.Directory
	}
	return array && *job.Workdir == path.Join(lookup.Directory, index)
}
