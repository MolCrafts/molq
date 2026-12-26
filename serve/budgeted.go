package serve

import (
	"context"
	"encoding/json"
	"errors"
	"io"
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

// budgeted holds the submissions of any Scheduler to the budgets of this
// machine. A submission without room waits in the registry under an ID of
// molq's own, which stays valid after the Scheduler has the job.
type budgeted struct {
	scheduler.Scheduler
	service *Service
	cluster string
	// machine is the capacity of the machine that molq opens for the Cluster's
	// jobs, or nil. Such a Cluster gets jobs only from the queue.
	machine *demand
}

func memberID(id string, index int) string { return id + "_" + strconv.Itoa(index) }

func memberDirectory(directory string, index int) string {
	return path.Join(directory, strconv.Itoa(index))
}

func queueStoreError(err error) error {
	return protocol.Fail("STATE_BUSY", "Cannot read or write the job queue", map[string]any{"detail": err.Error()})
}

// Close releases the wrapped Scheduler's helper process, if it has one.
func (b *budgeted) Close() error {
	if closer, ok := b.Scheduler.(io.Closer); ok {
		return closer.Close()
	}
	return nil
}

func (b *budgeted) Validate(spec map[string]any) error {
	if err := b.Scheduler.Validate(spec); err != nil {
		return err
	}
	return b.service.budget().check(b.demand(spec))
}

// demand is what must fit the budgets before a job can start.
func (b *budgeted) demand(spec map[string]any) demand {
	if b.machine != nil {
		return *b.machine
	}
	return demandOf(spec)
}

func (b *budgeted) Submit(ctx context.Context, spec map[string]any, directory string) (scheduler.Job, error) {
	budget, need := b.service.budget(), b.demand(spec)
	if err := budget.check(need); err != nil {
		return scheduler.Job{}, err
	}
	record := queueRecord{Spec: spec, Lookup: scheduler.SubmissionLookup{
		Directory: directory, Since: time.Now().UTC(), Name: stringField(mapValue(spec["scheduling"])["name"]),
		Indices: arrayIndices(spec), RequestKey: scheduler.RequestKey(ctx),
	}}
	if b.machine != nil {
		need = demand{} // The machine holds the place.
	} else if !budget.apply(need) && len(record.dependencies()) == 0 {
		return b.Scheduler.Submit(ctx, spec, directory)
	}
	body, err := json.Marshal(record)
	if err != nil {
		return scheduler.Job{}, err
	}
	row := registry.QueueEntry{ID: queuePrefix + path.Base(directory), ClusterID: b.cluster, Directory: directory,
		State: registry.QueueWaiting, GPUs: need.gpus, CPUs: need.cpus, Record: body}
	store := b.service.Registry
	if err := store.Enqueue(ctx, row); err != nil {
		return scheduler.Job{}, queueStoreError(err)
	}
	if b.machine != nil {
		b.service.queue.nudge()
		return groupJob(row.ID, b.waiting(ctx, row, record), record), nil
	}
	claimed, ok, err := store.TakeTurn(ctx, func(rows []registry.QueueEntry, machines []registry.Machine) registry.Turn {
		if next := nextTurn(rows, machines, budget, time.Now(), nil); next.Start == row.ID {
			return next
		}
		return registry.Turn{} // An older submission goes first.
	})
	if err != nil || !ok {
		// The entry is stored, so a busy registry only delays the start.
		return groupJob(row.ID, b.waiting(ctx, row, record), record), nil
	}
	job, err := b.hand(ctx, claimed, record, false)
	if failure, ok := err.(*protocol.Error); ok && failure.Outcome == "not_applied" {
		_ = store.DropQueued(context.WithoutCancel(ctx), row.ID)
	}
	return job, err
}

// hand submits one claimed entry and records what the Scheduler answered. An
// unknown outcome leaves the entry starting; releasePlaces looks for the job.
func (b *budgeted) hand(ctx context.Context, row registry.QueueEntry, record queueRecord, renamed bool) (scheduler.Job, error) {
	if b.machine != nil {
		if err := b.checkProject(ctx, row.Directory); err != nil {
			return scheduler.Job{}, err
		}
	}
	spec, err := b.nativeSpec(ctx, record.Spec)
	if err != nil {
		return scheduler.Job{}, err
	}
	job, err := b.Scheduler.Submit(scheduler.WithRequestKey(ctx, record.Lookup.RequestKey), spec, row.Directory)
	if err != nil {
		if failure, ok := err.(*protocol.Error); ok {
			if id := stringField(failure.Context["native_id"]); id != "" && failure.Outcome != "not_applied" {
				record.Lookup.NativeID = id
				_, _ = b.service.moveQueued(ctx, row, registry.QueueStarting, record)
			}
		}
		return scheduler.Job{}, err
	}
	record.accept(row.ID, job, renamed)
	// The Scheduler has the job even if this write fails: the entry then stays
	// starting, and releasePlaces finds the job again.
	_, _ = b.service.moveQueued(ctx, row, registry.QueueActive, record)
	return job, nil
}

// checkProject does on the open machine what a submission could not do yet.
func (b *budgeted) checkProject(ctx context.Context, directory string) error {
	cluster, err := b.service.Registry.Get(b.cluster)
	if err != nil {
		return err
	}
	project, _ := scheduler.RunLocation(directory)
	physical, err := physicalProject(ctx, b.service.runner(cluster), project, "")
	if err == nil && physical != project {
		err = protocol.Fail("INVALID_INPUT", "project_root is a link on this machine; submit with the physical path", map[string]any{"project_root": project, "physical": physical})
	}
	return err
}

// waiting describes an entry the Scheduler does not know, and what it waits for.
func (b *budgeted) waiting(ctx context.Context, row registry.QueueEntry, record queueRecord) []scheduler.Job {
	jobs := record.jobs(row, b.service.budget())
	if b.machine == nil || row.State == registry.QueueEnded {
		return jobs
	}
	machine, err := b.service.Registry.Machine(ctx, b.cluster)
	if err != nil {
		return jobs
	}
	diagnostic := map[string]any{"machine": machineState(machine), "gpus": b.machine.gpus, "cpus": b.machine.cpus}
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

// find looks for a job whose submission was interrupted.
func (b *budgeted) find(ctx context.Context, row registry.QueueEntry, record queueRecord) (queueRecord, bool) {
	job, err := b.Scheduler.RecoverSubmission(ctx, record.Lookup)
	if err == nil {
		record.accept(row.ID, job, true)
		moved, err := b.service.moveQueued(ctx, row, registry.QueueActive, record)
		return record, err == nil && moved
	}
	if time.Since(record.Lookup.Since) > queueSearchLimit && time.Since(row.ChangedAt) > queueSearchLimit {
		record.finish("failed", asData(err))
		_, _ = b.service.moveQueued(ctx, row, registry.QueueEnded, record)
	}
	return record, false
}

// nativeSpec replaces queue IDs in dependencies with the Scheduler's own.
func (b *budgeted) nativeSpec(ctx context.Context, spec map[string]any) (map[string]any, error) {
	if len((queueRecord{Spec: spec}).dependencies()) == 0 {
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
func (b *budgeted) entry(ctx context.Context, id string) (registry.QueueEntry, queueRecord, error) {
	row, err := b.service.Registry.Queued(ctx, queueID(id))
	if err == nil && row.ClusterID != b.cluster {
		err = os.ErrNotExist
	}
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return row, queueRecord{}, protocol.Fail("JOB_IDENTITY_UNVERIFIABLE", "molq no longer knows this queued job", map[string]any{"native_id": id})
		}
		return row, queueRecord{}, queueStoreError(err)
	}
	record, err := readQueueRecord(row)
	return row, record, err
}

func (b *budgeted) RecoverSubmission(ctx context.Context, lookup scheduler.SubmissionLookup) (scheduler.Job, error) {
	id := queuePrefix + path.Base(lookup.Directory)
	row, record, err := b.entry(ctx, id)
	if err != nil {
		if failure, ok := err.(*protocol.Error); ok && failure.Kind == "STATE_BUSY" {
			return scheduler.Job{}, err
		}
		return b.Scheduler.RecoverSubmission(ctx, lookup)
	}
	if row.State == registry.QueueStarting {
		if found, ok := b.find(ctx, row, record); ok {
			record = found
		} else {
			return scheduler.Job{}, protocol.FailOutcome("OUTCOME_UNKNOWN", "The Scheduler has no evidence of this submission yet", "unknown", nil)
		}
	}
	if len(record.Natives) == 0 {
		return groupJob(id, b.waiting(ctx, row, record), record), nil
	}
	ids := record.ids(id)
	if _, renamed := record.Natives[ids[0]]; !renamed {
		return b.Scheduler.RecoverSubmission(ctx, lookup)
	}
	project, _ := scheduler.RunLocation(row.Directory)
	known, err := b.QueryMany(ctx, ids, project)
	if err != nil {
		return scheduler.Job{}, err
	}
	jobs := make([]scheduler.Job, 0, len(ids))
	for _, member := range ids {
		job, ok := known[member]
		if !ok {
			return scheduler.Job{}, protocol.FailOutcome("OUTCOME_UNKNOWN", "The Scheduler does not report this job", "unknown", map[string]any{"native_id": member})
		}
		jobs = append(jobs, job)
	}
	return groupJob(id, jobs, record), nil
}

// groupJob is the answer to a submission: one job, or an array and its members.
func groupJob(id string, jobs []scheduler.Job, record queueRecord) scheduler.Job {
	if len(record.Lookup.Indices) == 0 {
		return jobs[0]
	}
	return scheduler.Job{NativeID: id, Members: jobs}
}

type jobQuery func(ctx context.Context, ids []string) (map[string]scheduler.Job, error)

func (b *budgeted) QueryMany(ctx context.Context, ids []string, projectRoot string) (map[string]scheduler.Job, error) {
	return b.query(ctx, ids, func(ctx context.Context, ids []string) (map[string]scheduler.Job, error) {
		return b.Scheduler.QueryMany(ctx, ids, projectRoot)
	})
}

func (b *budgeted) History(ctx context.Context, ids []string) (map[string]scheduler.Job, error) {
	return b.query(ctx, ids, b.Scheduler.History)
}

// query answers for jobs in the queue itself and asks the Scheduler about the rest.
func (b *budgeted) query(ctx context.Context, ids []string, ask jobQuery) (map[string]scheduler.Job, error) {
	own := map[string]scheduler.Job{}
	renamed := map[string]string{}
	var natives []string
	for _, id := range ids {
		if queueID(id) == "" {
			natives = append(natives, id)
			continue
		}
		row, record, err := b.entry(ctx, id)
		if failure, ok := err.(*protocol.Error); ok && failure.Kind == "JOB_IDENTITY_UNVERIFIABLE" {
			continue
		}
		if err != nil {
			return nil, err
		}
		if job, ok := record.Final[id]; ok {
			own[id] = job
			continue
		}
		if native, ok := record.Natives[id]; ok {
			renamed[native.ID] = id
			natives = append(natives, native.ID)
			own[id] = scheduler.Job{Incarnation: native.Incarnation}
			continue
		}
		for _, job := range b.waiting(ctx, row, record) {
			if job.NativeID == id {
				own[id] = job
			}
		}
	}
	if len(natives) == 0 {
		return own, nil
	}
	jobs, err := ask(ctx, natives)
	if err != nil {
		return nil, err
	}
	for native, id := range renamed {
		job, ok := jobs[native]
		expected := own[id].Incarnation
		delete(jobs, native)
		delete(own, id)
		if ok {
			own[id] = publicJob(job, id, expected)
		}
	}
	for id, job := range own {
		jobs[id] = job
	}
	return jobs, nil
}

// publicJob shows a native job under the ID handed out while it waited. A
// reused native ID keeps its own incarnation, so its JobRef does not match.
func publicJob(job scheduler.Job, id, incarnation string) scheduler.Job {
	if job.Incarnation == incarnation {
		job.Incarnation = id
	}
	job.NativeID = id
	return job
}

func (b *budgeted) List(ctx context.Context, projectRoot string) ([]scheduler.Job, error) {
	if b.machine != nil {
		return b.listQueue(ctx, projectRoot)
	}
	jobs, err := b.Scheduler.List(ctx, projectRoot)
	if err != nil {
		return nil, err
	}
	return b.merge(ctx, jobs, func(row registry.QueueEntry, _ scheduler.Job) bool { return row.State != registry.QueueEnded })
}

// listQueue lists the unfinished jobs of a machine. They all came through the
// queue, so it answers also while the machine is closed.
func (b *budgeted) listQueue(ctx context.Context, projectRoot string) ([]scheduler.Job, error) {
	rows, err := b.service.Registry.ClusterQueue(ctx, b.cluster)
	if err != nil {
		return nil, queueStoreError(err)
	}
	projects := map[string][]string{}
	for _, row := range rows {
		project, _ := scheduler.RunLocation(row.Directory)
		if row.State != registry.QueueEnded && (projectRoot == "" || projectRoot == project) {
			projects[project] = append(projects[project], row.ID)
		}
	}
	out := []scheduler.Job{}
	for project, ids := range projects {
		jobs, err := b.QueryMany(ctx, ids, project)
		if err != nil {
			return nil, err
		}
		for _, id := range ids {
			if job, ok := jobs[id]; ok && !scheduler.Terminal(job.State) {
				out = append(out, job)
			}
		}
	}
	slices.SortStableFunc(out, func(a, b scheduler.Job) int { return strings.Compare(text(a.SubmittedAt), text(b.SubmittedAt)) })
	return out, nil
}

func text(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func (b *budgeted) HistoryRange(ctx context.Context, since, until time.Time) ([]scheduler.Job, error) {
	var jobs []scheduler.Job
	if b.machine == nil {
		var err error
		if jobs, err = b.Scheduler.HistoryRange(ctx, since, until); err != nil {
			return nil, err
		}
	}
	return b.merge(ctx, jobs, func(row registry.QueueEntry, job scheduler.Job) bool {
		at, ok := stamp(job.EndedAt)
		return row.State == registry.QueueEnded && ok && !at.Before(since) && at.Before(until)
	})
}

// merge renames native jobs that waited and adds the ones only the queue knows.
func (b *budgeted) merge(ctx context.Context, jobs []scheduler.Job, include func(registry.QueueEntry, scheduler.Job) bool) ([]scheduler.Job, error) {
	rows, err := b.service.Registry.ClusterQueue(ctx, b.cluster)
	if err != nil {
		return nil, queueStoreError(err)
	}
	names := map[nativeIdentity]string{}
	var own []scheduler.Job
	for _, row := range rows {
		record, err := readQueueRecord(row)
		if err != nil {
			return nil, queueStoreError(err)
		}
		for _, job := range record.Final {
			if include(row, job) {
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
			if include(row, job) {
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

// native returns the Scheduler's identity of a job, or the entry that shows
// why it has none.
func (b *budgeted) native(ctx context.Context, job scheduler.Job) (scheduler.Job, *registry.QueueEntry, queueRecord, error) {
	if queueID(job.NativeID) == "" {
		return job, nil, queueRecord{}, nil
	}
	row, record, err := b.entry(ctx, job.NativeID)
	if err != nil {
		return job, nil, record, err
	}
	native, ok := record.Natives[job.NativeID]
	if !ok {
		return job, &row, record, nil
	}
	job.NativeID, job.Incarnation = native.ID, native.Incarnation
	return job, nil, record, nil
}

// Cancel removes a waiting submission from the queue. Cancelling one member of
// a waiting array removes the whole array, which is still one submission.
func (b *budgeted) Cancel(ctx context.Context, job scheduler.Job) (map[string]any, error) {
	job, row, record, err := b.native(ctx, job)
	if err != nil {
		return nil, err
	}
	if row == nil {
		return b.Scheduler.Cancel(ctx, job)
	}
	switch row.State {
	case registry.QueueEnded:
		return map[string]any{"outcome": "already_terminal"}, nil
	case registry.QueueWaiting:
		record.finish("cancelled", nil)
		moved, err := b.service.moveQueued(ctx, *row, registry.QueueEnded, record)
		if err != nil {
			return nil, queueStoreError(err)
		}
		if moved {
			return map[string]any{"outcome": "accepted"}, nil
		}
	}
	return nil, protocol.Fail("STATE_BUSY", "The job is being submitted right now; cancel it again in a moment", nil)
}

func (b *budgeted) Requeue(ctx context.Context, job scheduler.Job) error {
	job, row, _, err := b.native(ctx, job)
	if err != nil {
		return err
	}
	if row != nil {
		return protocol.Fail("INVALID_INPUT", "The job has not started; submit it again instead", nil)
	}
	return b.Scheduler.Requeue(ctx, job)
}

func (b *budgeted) Connect(ctx context.Context, job scheduler.Job) (map[string]any, error) {
	job, row, _, err := b.native(ctx, job)
	if err != nil {
		return nil, err
	}
	if row != nil {
		return nil, protocol.Fail("INVALID_INPUT", "The job still waits for its turn; there is no allocation to connect to", nil)
	}
	return b.Scheduler.Connect(ctx, job)
}
