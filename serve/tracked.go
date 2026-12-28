package serve

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/registry"
	"github.com/MolCrafts/molq/scheduler"
)

// tracked puts the job table in front of any Scheduler. Every submission has a
// row before the Scheduler hears of it, waits there while the budgets of this
// computer have no room, and leaves its end there. A job that waited keeps the
// ID molq gave it.
type tracked struct {
	scheduler.Scheduler
	service    *Service
	cluster    string
	definition map[string]any
	// machine is the capacity of the machine that molq opens for the Cluster's
	// jobs, or nil. Such a Cluster gets jobs only from the queue.
	machine *demand
}

// program reports that a program of the site is the Scheduler. molq then knows
// its jobs under IDs of its own only.
func (b *tracked) program() bool { return mapValue(b.definition["scheduler"])["command"] != nil }

// onlyRecorded reports that the job table is all there is to list: the Scheduler
// has no other jobs, or tells of none.
func (b *tracked) onlyRecorded() bool { return b.machine != nil || b.program() }

// forgotten is the gap in a history that starts before the records do, or nil.
func (b *tracked) forgotten(since time.Time) []map[string]any {
	if !b.onlyRecorded() || !since.Before(time.Now().Add(-jobRetention)) {
		return nil
	}
	return []map[string]any{protocol.Fail("PARTIAL_FAILURE", "molq keeps the jobs of this Cluster for a limited time after their end",
		map[string]any{"kept_seconds": int(jobRetention.Seconds())}).Data()}
}

func memberID(id string, index int) string { return id + "_" + strconv.Itoa(index) }

func memberDirectory(directory string, index int) string {
	return path.Join(directory, strconv.Itoa(index))
}

func storeError(err error) error {
	return protocol.Fail("STATE_BUSY", "Cannot read or write the job table", map[string]any{"detail": err.Error()})
}

func (b *tracked) Validate(spec map[string]any) error {
	if len(container(spec)) > 0 && b.machine == nil {
		return protocol.Fail("INVALID_INPUT", "Only a Cluster whose machines molq opens can run a job in an image of its own", nil)
	}
	if err := b.Scheduler.Validate(spec); err != nil {
		return err
	}
	return b.service.budget().check(b.demand(spec))
}

// size is what the machine of a job takes from the budgets.
func (b *tracked) size(record jobRecord) demand {
	if record.Machine != nil {
		return machineDemand(&registry.Machine{Capacity: record.Machine.Capacity})
	}
	return *b.machine
}

// demand is what must fit the budgets before a job can start.
func (b *tracked) demand(spec map[string]any) demand {
	if b.machine != nil && len(container(spec)) == 0 {
		return *b.machine
	}
	return demandOf(spec)
}

// submit stores a submission and hands it to the Scheduler when there is room.
func (b *tracked) submit(ctx context.Context, params, spec map[string]any, directory string, revision int) (any, error) {
	budget, need := b.service.budget(), b.demand(spec)
	if err := budget.check(need); err != nil {
		return nil, err
	}
	record := jobRecord{Spec: spec, Revision: revision, Lookup: scheduler.SubmissionLookup{
		Directory: directory, Since: time.Now().UTC(), Name: stringField(mapValue(spec["scheduling"])["name"]),
		Indices: arrayIndices(spec),
	}}
	row := registry.Job{ID: queuePrefix + path.Base(directory), ClusterID: b.cluster, Machine: b.cluster, Directory: directory,
		State: registry.Waiting, RequestKey: submissionDigest(stringField(params["request_key"]))}
	if row.RequestKey != "" {
		record.Fingerprint = fingerprint("jobs.submit", params)
	}
	var err error
	if record.Machine, err = b.describeMachine(spec); err != nil {
		return nil, err
	}
	if record.Machine != nil {
		row.Machine = row.ID
	}
	if b.machine != nil {
		need = demand{} // The machine holds the place.
	} else if !budget.apply(need) && len(record.dependencies()) == 0 {
		row.State = registry.Starting
	}
	row.GPUs, row.CPUs = need.gpus, need.cpus
	if row.State == registry.Waiting || b.program() {
		if record.Result, err = b.answer(groupJob(row.ID, b.waiting(ctx, row, record), record), record); err != nil {
			return nil, err
		}
	}
	body, err := json.Marshal(record)
	if err != nil {
		return nil, err
	}
	row.Record = body
	store := b.service.Registry
	added, err := store.AddJob(ctx, row)
	if err != nil {
		return nil, storeError(err)
	}
	if !added {
		if row, err = store.Requested(ctx, row.RequestKey); err != nil {
			return nil, storeError(err)
		}
		if record, err = readJobRecord(row); err != nil {
			return nil, storeError(err)
		}
		return repeated(params, record)
	}
	if b.machine != nil {
		b.service.queue.nudge()
		return record.Result, nil
	}
	if row.State == registry.Waiting {
		claimed, ok, err := store.TakeTurn(ctx, func(rows []registry.Job, machines []registry.Machine) registry.Turn {
			if next := nextTurn(rows, machines, budget, time.Now(), nil); next.Start == row.ID {
				return next
			}
			return registry.Turn{} // An older submission goes first.
		})
		if err != nil || !ok {
			// The job is stored, so a busy registry only delays the start.
			return record.Result, nil
		}
		row = claimed
	}
	result, err := b.hand(ctx, row, record, b.program())
	if failure, ok := err.(*protocol.Error); ok && failure.Outcome == "not_applied" {
		b.refused(ctx, row, record, err)
		if row.RequestKey == "" {
			_ = store.DropJobs(context.WithoutCancel(ctx), row.ID) // The caller has the answer.
		}
	}
	if err != nil {
		return nil, err
	}
	return result, nil
}

// answer is what a submission returns for a job.
func (b *tracked) answer(job scheduler.Job, record jobRecord) (map[string]any, error) {
	return b.service.submissionResult(map[string]any{"id": b.cluster}, job, record.Revision, record.Lookup.Directory)
}

// refused ends a job its Scheduler did not take.
func (b *tracked) refused(ctx context.Context, row registry.Job, record jobRecord, reason error) {
	if failure, ok := reason.(*protocol.Error); ok && failure.Kind == "SUBMISSION_REJECTED" {
		_ = b.removeFiles(ctx, row, record, nil)
	}
	record.finish("failed", asData(reason))
	_, _ = b.service.moveJob(ctx, row, registry.Ended, record)
}

// hand submits one claimed job and records what the Scheduler answered. renamed
// keeps the ID the caller got while the job waited. An unknown outcome leaves the
// job starting; releasePlaces looks for it.
func (b *tracked) hand(ctx context.Context, row registry.Job, record jobRecord, renamed bool) (map[string]any, error) {
	if b.machine != nil {
		if err := b.checkProject(ctx, row); err != nil {
			return nil, err
		}
	}
	spec, err := b.nativeSpec(ctx, record.Spec)
	if err != nil {
		return nil, err
	}
	job, err := b.at(row, record).Submit(ctx, spec, row.Directory)
	if err != nil {
		if failure, ok := err.(*protocol.Error); ok && failure.Outcome != "not_applied" {
			record.Lookup.NativeID, record.Adrift = stringField(failure.Context["native_id"]), true
			_, _ = b.service.moveJob(ctx, row, registry.Starting, record)
			b.service.queue.nudge()
		}
		return nil, err
	}
	if err := b.accept(row, &record, job, renamed); err != nil {
		return nil, err
	}
	// The Scheduler has the job even if this write fails: the row then stays
	// starting, and releasePlaces finds the job again.
	_, _ = b.service.moveJob(ctx, row, registry.Active, record)
	return record.Result, nil
}

func (b *tracked) accept(row registry.Job, record *jobRecord, job scheduler.Job, renamed bool) error {
	if !renamed {
		result, err := b.answer(job, *record)
		if err != nil {
			return protocol.FailOutcome("OUTCOME_UNKNOWN", "Cannot verify the submitted job", "unknown", map[string]any{"native_id": job.NativeID, "detail": err.Error()})
		}
		record.Result = result
	}
	record.accept(row.ID, job, renamed)
	return nil
}

// checkProject does on the open machine what a submission could not do yet.
func (b *tracked) checkProject(ctx context.Context, row registry.Job) error {
	project, _ := scheduler.RunLocation(row.Directory)
	physical, err := physicalProject(ctx, b.runner(row), project, "")
	if err == nil && physical != project {
		err = protocol.Fail("INVALID_INPUT", "project_root is a link on this machine; submit with the physical path", map[string]any{"project_root": project, "physical": physical})
	}
	return err
}

// waiting describes an entry the Scheduler does not know, and what it waits for.
func (b *tracked) waiting(ctx context.Context, row registry.Job, record jobRecord) []scheduler.Job {
	jobs := record.jobs(row, b.service.budget())
	if b.machine == nil || row.Over() {
		return jobs
	}
	machine, err := b.service.Registry.Machine(ctx, row.Machine)
	if err != nil {
		return jobs
	}
	size := b.size(record)
	diagnostic := map[string]any{"machine": machineState(machine), "gpus": size.gpus, "cpus": size.cpus}
	if machine.Failure != nil {
		diagnostic["error"] = machine.Failure
	} else if record.Failure != nil {
		diagnostic["error"] = record.Failure
	}
	for index := range jobs {
		jobs[index].NativeDiagnostic = diagnostic
	}
	return jobs
}

// searchedLong reports that an interrupted submission is older than any delay
// with which a Scheduler shows a new job.
func searchedLong(row registry.Job, record jobRecord) bool {
	return time.Since(record.Lookup.Since) > queueSearchLimit && time.Since(row.ChangedAt) > queueSearchLimit
}

// find looks for a job whose submission was interrupted.
func (b *tracked) find(ctx context.Context, row registry.Job, record jobRecord) (jobRecord, bool) {
	job, err := b.at(row, record).RecoverSubmission(ctx, record.Lookup)
	if err == nil {
		if err = b.accept(row, &record, job, record.Result != nil); err == nil {
			moved, err := b.service.moveJob(ctx, row, registry.Active, record)
			return record, err == nil && moved
		}
	}
	// Only the Scheduler's own answer ends the search: a job behind a broken
	// connection may well run.
	if scheduler.Absent(err) && searchedLong(row, record) {
		record.finish("failed", asData(err))
		_, _ = b.service.moveJob(ctx, row, registry.Ended, record)
	}
	return record, false
}

// nativeSpec replaces queue IDs in dependencies with the Scheduler's own.
func (b *tracked) nativeSpec(ctx context.Context, spec map[string]any) (map[string]any, error) {
	if len((jobRecord{Spec: spec}).dependencies()) == 0 {
		return spec, nil
	}
	spec = mapValue(deepCopy(spec))
	for _, edge := range anySlice(mapValue(spec["scheduling"])["dependencies"]) {
		ref := mapValue(mapValue(edge)["ref"])
		id := stringField(ref["native_id"])
		if queueID(id) == "" {
			continue
		}
		_, record, err := b.entry(ctx, id)
		if err != nil {
			return nil, err
		}
		native, ok := record.Natives[id]
		if !ok {
			return nil, protocol.Fail("INVALID_INPUT", "A job this one depends on never started", map[string]any{"native_id": id})
		}
		ref["native_id"], ref["incarnation"] = native.ID, native.Incarnation
	}
	return spec, nil
}

// entry reads the queue entry behind a queue ID, or os.ErrNotExist.
func (b *tracked) entry(ctx context.Context, id string) (registry.Job, jobRecord, error) {
	row, err := b.service.Registry.Job(ctx, queueID(id))
	if err == nil && row.ClusterID != b.cluster {
		err = os.ErrNotExist
	}
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return row, jobRecord{}, protocol.Fail("JOB_IDENTITY_UNVERIFIABLE", "molq no longer knows this job", map[string]any{"native_id": id})
		}
		return row, jobRecord{}, storeError(err)
	}
	record, err := readJobRecord(row)
	return row, record, err
}

// groupJob is the answer to a submission: one job, or an array and its members.
func groupJob(id string, jobs []scheduler.Job, record jobRecord) scheduler.Job {
	if len(record.Lookup.Indices) == 0 {
		return jobs[0]
	}
	return scheduler.Job{NativeID: id, Members: jobs}
}

type jobQuery func(ctx context.Context, item scheduler.Scheduler, ids []string) (map[string]scheduler.Job, error)

func (b *tracked) QueryMany(ctx context.Context, ids []string, projectRoot string) (map[string]scheduler.Job, error) {
	return b.query(ctx, ids, func(ctx context.Context, item scheduler.Scheduler, ids []string) (map[string]scheduler.Job, error) {
		return item.QueryMany(ctx, ids, projectRoot)
	})
}

func (b *tracked) History(ctx context.Context, ids []string) (map[string]scheduler.Job, error) {
	return b.query(ctx, ids, func(ctx context.Context, item scheduler.Scheduler, ids []string) (map[string]scheduler.Job, error) {
		return item.History(ctx, ids)
	})
}

// query answers for jobs in the queue itself and asks the Scheduler about the
// rest. With an error it still returns the jobs of the machines that answered.
func (b *tracked) query(ctx context.Context, ids []string, ask jobQuery) (map[string]scheduler.Job, error) {
	own := map[string]scheduler.Job{}
	// Two machines may give the same native ID, so each is asked on its own.
	type place struct {
		item    scheduler.Scheduler
		natives []string
		renamed map[string]string
		places  map[string]string // directories of jobs that do not say themselves
		row     registry.Job
	}
	places := map[string]*place{}
	at := func(row registry.Job, record jobRecord) *place {
		if places[row.Machine] == nil {
			places[row.Machine] = &place{item: b.at(row, record), renamed: map[string]string{}, places: map[string]string{}, row: row}
		}
		return places[row.Machine]
	}
	for _, id := range ids {
		if queueID(id) == "" {
			here := at(registry.Job{ClusterID: b.cluster, Machine: b.cluster}, jobRecord{})
			here.natives = append(here.natives, id)
			continue
		}
		row, record, err := b.entry(ctx, id)
		if failure, ok := err.(*protocol.Error); ok && failure.Kind == "JOB_IDENTITY_UNVERIFIABLE" {
			continue
		}
		if err != nil {
			return nil, err
		}
		if job, ok := record.ends(row)[id]; ok {
			own[id] = job
			continue
		}
		if native, ok := record.Natives[id]; ok {
			there := at(row, record)
			there.natives = append(there.natives, native.ID)
			there.renamed[native.ID] = id
			if len(record.Lookup.Indices) == 0 {
				there.places[id] = row.Directory
			}
			own[id] = scheduler.Job{Incarnation: native.Incarnation}
			continue
		}
		for _, job := range b.waiting(ctx, row, record) {
			if job.NativeID == id {
				own[id] = job
			}
		}
	}
	jobs := map[string]scheduler.Job{}
	var failure error
	for _, there := range places {
		known, err := ask(ctx, there.item, there.natives)
		if err != nil {
			failure = err // The jobs it still knows are as good as any.
		}
		for native, id := range there.renamed {
			job, ok := known[native]
			expected := own[id].Incarnation
			delete(known, native)
			delete(own, id)
			if ok {
				own[id] = shown(there.row, publicJob(job.In(there.places[id]), id, expected))
			}
		}
		for id, job := range known {
			jobs[id] = job
		}
	}
	for id, job := range own {
		jobs[id] = job
	}
	return jobs, failure
}

// publicJob shows a native job under the ID handed out while it waited. A
// reused native ID keeps its own incarnation, so its JobRef does not match.
func publicJob(job scheduler.Job, id, incarnation string) scheduler.Job {
	if job.NativeID != id && job.Incarnation == incarnation {
		job.Incarnation = id
	}
	job.NativeID = id
	return job
}

// List returns the unfinished jobs. With an error it still returns the ones the
// Scheduler could read, and so does HistoryRange.
func (b *tracked) List(ctx context.Context, projectRoot string) ([]scheduler.Job, error) {
	if b.onlyRecorded() {
		return b.listQueue(ctx, projectRoot)
	}
	jobs, partial := b.Scheduler.List(ctx, projectRoot)
	if partial != nil && len(jobs) == 0 {
		return nil, partial
	}
	// A job that ended a moment ago may still be listed, under its own ID.
	merged, err := b.merge(ctx, jobs, time.Now().Add(-time.Hour), func(job scheduler.Job) bool { return !scheduler.Terminal(job.State) })
	if err != nil {
		return nil, err
	}
	return merged, partial
}

// listQueue lists the unfinished jobs that molq submitted, where there are no
// others. It answers also while a machine is closed, and with an error it still
// returns the jobs of the machines that answered.
func (b *tracked) listQueue(ctx context.Context, projectRoot string) ([]scheduler.Job, error) {
	rows, err := b.service.Registry.ClusterJobs(ctx, b.cluster, time.Now())
	if err != nil {
		return nil, storeError(err)
	}
	projects := map[string][]string{}
	for _, row := range rows {
		project, _ := scheduler.RunLocation(row.Directory)
		if !row.Over() && (projectRoot == "" || projectRoot == project) {
			projects[project] = append(projects[project], row.ID)
		}
	}
	out := []scheduler.Job{}
	var failure error
	for project, ids := range projects {
		jobs, err := b.QueryMany(ctx, ids, project)
		if err != nil {
			failure = err
		}
		for _, id := range ids {
			if job, ok := jobs[id]; ok && !scheduler.Terminal(job.State) {
				out = append(out, job)
			}
		}
	}
	slices.SortStableFunc(out, func(a, b scheduler.Job) int { return strings.Compare(textOf(a.SubmittedAt), textOf(b.SubmittedAt)) })
	return out, failure
}

func (b *tracked) HistoryRange(ctx context.Context, since, until time.Time) ([]scheduler.Job, error) {
	var jobs []scheduler.Job
	var partial error
	if !b.onlyRecorded() {
		if jobs, partial = b.Scheduler.HistoryRange(ctx, since, until); partial != nil && len(jobs) == 0 {
			return nil, partial
		}
	}
	merged, err := b.merge(ctx, jobs, since, func(job scheduler.Job) bool {
		at, ok := stamp(job.EndedAt)
		return scheduler.Terminal(job.State) && ok && !at.Before(since) && at.Before(until)
	})
	if err != nil {
		return nil, err
	}
	return merged, partial
}

// merge renames native jobs that waited and adds the ones molq has on record,
// from the jobs that did not end before since.
func (b *tracked) merge(ctx context.Context, jobs []scheduler.Job, since time.Time, include func(scheduler.Job) bool) ([]scheduler.Job, error) {
	rows, err := b.service.Registry.ClusterJobs(ctx, b.cluster, since)
	if err != nil {
		return nil, storeError(err)
	}
	names := map[nativeIdentity]string{}
	var own []scheduler.Job
	for _, row := range rows {
		record, err := readJobRecord(row)
		if err != nil {
			return nil, storeError(err)
		}
		for _, job := range record.ends(row) {
			if include(job) {
				own = append(own, job)
			}
		}
		for public, native := range record.Natives {
			if public != native.ID {
				names[native] = public
			}
		}
		if len(record.Natives) > 0 {
			continue
		}
		for _, job := range record.jobs(row, budgets{}) {
			if include(job) {
				own = append(own, job)
			}
		}
	}
	out := make([]scheduler.Job, 0, len(jobs)+len(own))
	for _, job := range jobs {
		if public, ok := names[nativeIdentity{ID: job.NativeID, Incarnation: job.Incarnation}]; ok {
			job = publicJob(job, public, job.Incarnation)
		}
		out = append(out, job)
	}
	return append(out, own...), nil
}

// native returns the Scheduler's identity of a job, if it has one, and its row.
func (b *tracked) native(ctx context.Context, job scheduler.Job) (scheduler.Job, bool, registry.Job, jobRecord, error) {
	if queueID(job.NativeID) == "" {
		return job, true, registry.Job{ClusterID: b.cluster, Machine: b.cluster, State: registry.Active}, jobRecord{}, nil
	}
	row, record, err := b.entry(ctx, job.NativeID)
	native, ok := record.Natives[job.NativeID]
	if ok {
		job.NativeID, job.Incarnation = native.ID, native.Incarnation
	}
	return job, ok, row, record, err
}

// Cancel removes a waiting submission. Cancelling one member of
// a waiting array removes the whole array, which is still one submission.
func (b *tracked) Cancel(ctx context.Context, job scheduler.Job) (map[string]any, error) {
	job, started, row, record, err := b.native(ctx, job)
	switch {
	case err != nil:
		return nil, err
	case row.Over():
		return map[string]any{"outcome": "already_terminal"}, nil
	case started:
		return b.at(row, record).Cancel(ctx, job)
	case row.State == registry.Waiting:
		record.finish("cancelled", nil)
		moved, err := b.service.moveJob(ctx, row, registry.Ended, record)
		if err != nil {
			return nil, storeError(err)
		}
		if moved {
			return map[string]any{"outcome": "accepted"}, nil
		}
	case row.State == registry.Starting && searchedLong(row, record):
		// Nobody can say whether the Scheduler has it: give up on request only.
		record.finish("cancelled", protocol.FailOutcome("OUTCOME_UNKNOWN", "Given up while its submission had an unknown outcome; the Scheduler may still run it", "unknown",
			map[string]any{"native_id": record.Lookup.NativeID}).Data())
		moved, err := b.service.moveJob(ctx, row, registry.Ended, record)
		if err != nil {
			return nil, storeError(err)
		}
		if moved {
			b.service.queue.nudge()
			return map[string]any{"outcome": "accepted"}, nil
		}
	}
	return nil, protocol.Fail("STATE_BUSY", "The job is being submitted right now; cancel it again in a moment", nil)
}

// abandon ends a cancelled job whose own machine does not answer. The machine is
// there for this job only, so the queue then closes it.
func (b *tracked) abandon(ctx context.Context, ref map[string]any) bool {
	row, record, err := b.entry(ctx, stringField(ref["native_id"]))
	if err != nil || !row.Alone() || row.Over() || ref["incarnation"] != ref["native_id"] {
		return false
	}
	record.giveUp(row, "cancelled", "cancelled")
	record.incomplete(protocol.Fail("TRANSPORT_UNAVAILABLE", "The machine did not answer when the job was cancelled, so its results are lost", nil))
	moved, err := b.service.moveJob(ctx, row, registry.Ended, record)
	b.service.queue.nudge()
	return err == nil && moved
}

func (b *tracked) Requeue(ctx context.Context, job scheduler.Job) error {
	known := job
	job, started, _, _, err := b.native(ctx, job)
	if err != nil {
		return err
	}
	if !started {
		return protocol.Fail("INVALID_INPUT", "The job has not started; submit it again instead", nil)
	}
	row, record, err := b.service.recorded(ctx, known)
	if err != nil {
		return b.Scheduler.Requeue(ctx, job) // Not submitted by this molq.
	}
	if row.Over() {
		// The new run writes where the first one did.
		if _, err := runFileScript(ctx, b.runner(row), true, row.Directory, `for d do mkdir -p -- "$d" || exit 1; done`, record.directories(row)...); err != nil {
			return err
		}
	}
	if err := b.Scheduler.Requeue(ctx, job); err != nil {
		return err
	}
	record.Final, record.Lost, record.Left = nil, false, false
	if _, err := b.service.moveJob(ctx, row, registry.Active, record); err != nil {
		return storeError(err)
	}
	return nil
}
