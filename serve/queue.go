package serve

import (
	"context"
	"encoding/json"
	"slices"
	"sync"
	"time"

	"github.com/MolCrafts/molq/lifecycle"
	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/registry"
	"github.com/MolCrafts/molq/scheduler"
)

// queueInterval is how often serve asks about the unfinished jobs it counts. It
// is a variable for tests.
var queueInterval = 15 * time.Second

const (
	// A submission takes at most 120 s, so a longer start lost its process.
	queueStartLimit = 3 * time.Minute
	// How long molq looks for a job whose submission has an unknown outcome.
	queueSearchLimit = 15 * time.Minute
	// How long a job may be missing from its Scheduler before its place is free.
	queueAbsentLimit = 5 * time.Minute
)

// jobRetention is how long the record and the output of an ended job stay. It is
// a variable for tests.
var jobRetention = 3 * 24 * time.Hour

// jobQueue starts waiting jobs when gpu_budget and cpu_budget allow, and
// follows every job to its end.
type jobQueue struct {
	service *Service
	cancel  context.CancelFunc
	done    chan struct{}
	// refresh lets one caller at a time make the native queries that free places.
	refresh sync.Mutex
	wake    chan struct{}
	calls   sync.WaitGroup // to the lifecycles of machines, and for output
	// collecting lets one caller at a time bring output in.
	collecting sync.Mutex
	pruned     time.Time
}

func startQueue(s *Service) *jobQueue {
	ctx, cancel := context.WithCancel(context.Background())
	q := &jobQueue{service: s, cancel: cancel, done: make(chan struct{}), wake: make(chan struct{}, 1)}
	go func() {
		defer close(q.done)
		ticker := time.NewTicker(queueInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			case <-q.wake:
			}
			q.advance(ctx)
		}
	}()
	return q
}

// stop waits for a submission that is being handed to its Scheduler.
func (q *jobQueue) stop() {
	q.cancel()
	<-q.done
	q.calls.Wait()
}

// nudge starts the next round now.
func (q *jobQueue) nudge() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

func (q *jobQueue) advance(ctx context.Context) {
	defer recovered("the job queue", nil)
	s := q.service
	q.prune(ctx)
	rows, err := s.Registry.OpenJobs(ctx)
	if err != nil {
		return
	}
	if len(rows) == 0 {
		machines, err := s.Registry.Machines(ctx)
		if err != nil || !slices.ContainsFunc(machines, func(item registry.Machine) bool { return item.State != "" }) {
			return
		}
	}
	s.releasePlaces(ctx)
	unreachable := map[string]bool{}
	for ctx.Err() == nil {
		budget := s.budget()
		row, ok, err := s.Registry.TakeTurn(ctx, func(rows []registry.Job, machines []registry.Machine) registry.Turn {
			return nextTurn(rows, machines, budget, time.Now(), unreachable)
		})
		if err != nil || !ok {
			break
		}
		if row.ID == "" {
			s.Notify() // A machine opens or closes.
			continue
		}
		// A started submission is finished even when serve is stopping.
		startCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 120*time.Second)
		again := s.startQueued(startCtx, row, budget)
		cancel()
		s.Notify()
		unreachable[row.Machine] = !again
	}
	q.tend(ctx)
	q.collect(ctx)
}

// startQueued hands one claimed entry to its Scheduler. It reports false when
// the Scheduler is out of reach, so its Cluster waits for the next round.
func (s *Service) startQueued(ctx context.Context, row registry.Job, budget budgets) bool {
	record, err := readJobRecord(row)
	var item *tracked
	if err == nil {
		_, item, err = s.cluster(row.ClusterID)
	}
	if err == nil {
		need := demand{gpus: row.GPUs, cpus: row.CPUs}
		if item.machine != nil {
			need = item.size(record)
		}
		err = budget.check(need)
	}
	if err == nil {
		var release func()
		if release, err = s.acquire(ctx, row.Machine); err == nil {
			_, err = item.hand(ctx, row, record, true)
			release()
		}
	}
	failure, ok := err.(*protocol.Error)
	if err == nil || (ok && failure.Outcome != "not_applied") {
		return true // Started, or searched for by releasePlaces.
	}
	if protocol.Transient(err) {
		// Nothing was submitted: keep the place in the queue.
		record.Failure = asData(err)
		_, _ = s.moveJob(ctx, row, registry.Waiting, record)
		return false
	}
	if item != nil {
		item.refused(ctx, row, record, err)
	} else {
		record.finish("failed", asData(err))
		_, _ = s.moveJob(ctx, row, registry.Ended, record)
	}
	return true
}

func (s *Service) moveJob(ctx context.Context, row registry.Job, to string, record jobRecord) (bool, error) {
	if to == registry.Ended && row.RequestKey == "" {
		record.Result = nil // Only a repeated submission reads the answer again.
	}
	body, err := json.Marshal(record)
	if err != nil {
		return false, err
	}
	storeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return s.Registry.MoveJob(storeCtx, row.ID, row.State, to, body)
}

// releasePlaces asks the Schedulers about the jobs that hold a place and frees
// those of finished ones. A Scheduler that does not answer keeps its places.
func (s *Service) releasePlaces(ctx context.Context) {
	if !s.queue.refresh.TryLock() {
		return // Another caller is asking; a job it finds no room for waits a round.
	}
	defer s.queue.refresh.Unlock()
	rows, err := s.Registry.OpenJobs(ctx)
	if err != nil {
		return
	}
	groups := map[string][]registry.Job{}
	var ids []string
	for _, row := range rows {
		if row.State == registry.Waiting || row.State == registry.Finished ||
			(row.State == registry.Starting && time.Since(row.ChangedAt) < queueStartLimit && !adrift(row)) {
			continue
		}
		if groups[row.Machine] == nil {
			ids = append(ids, row.Machine)
		}
		groups[row.Machine] = append(groups[row.Machine], row)
	}
	runBatches(len(ids), func(i int) { s.releaseMachine(ctx, ids[i], groups[ids[i]]) })
}

func adrift(row registry.Job) bool {
	record, err := readJobRecord(row)
	return err == nil && record.Adrift
}

// releaseMachine asks about the jobs of one Cluster, or of one machine.
func (s *Service) releaseMachine(ctx context.Context, id string, rows []registry.Job) {
	queryCtx, cancel := context.WithTimeout(ctx, 120*time.Second)
	defer cancel()
	_, item, err := s.cluster(rows[0].ClusterID)
	if failure, ok := err.(*protocol.Error); ok && failure.Kind == "CLUSTER_NOT_FOUND" {
		for _, row := range rows {
			record, _ := readJobRecord(row)
			if len(record.Natives) == 0 {
				record.finish("failed", asData(err))
			}
			_, _ = s.moveJob(ctx, row, registry.Ended, record)
		}
		return
	}
	if err != nil {
		return
	}
	release, err := s.acquire(queryCtx, id)
	if err != nil {
		return
	}
	defer release()
	if item.machine != nil {
		machine, err := s.Registry.Machine(ctx, id)
		if err != nil {
			return
		}
		if machine.State != lifecycle.Open {
			// A machine closes only without jobs, so this one was lost with them.
			for _, row := range rows {
				record, _ := readJobRecord(row)
				record.giveUp(row, "node_failure")
				_, _ = s.moveJob(ctx, row, registry.Ended, record)
			}
			return
		}
	}
	records := map[string]jobRecord{}
	projects := map[string][]registry.Job{}
	natives := map[string][]string{}
	for _, row := range rows {
		record, err := readJobRecord(row)
		if err != nil {
			continue
		}
		if row.State == registry.Starting {
			// A repeated submission may have found it while this one waited.
			if row, err = s.Registry.Job(ctx, row.ID); err != nil || row.State != registry.Starting {
				continue
			}
			if record, err = readJobRecord(row); err == nil {
				item.find(queryCtx, row, record)
			}
			continue
		}
		project, _ := scheduler.RunLocation(row.Directory)
		records[row.ID] = record
		projects[project] = append(projects[project], row)
		for public, native := range record.Natives {
			if _, known := record.Final[public]; !known {
				natives[project] = append(natives[project], native.ID)
			}
		}
	}
	for project, rows := range projects {
		jobs, err := item.at(rows[0], records[rows[0].ID]).QueryMany(queryCtx, natives[project], project)
		if err != nil {
			return
		}
		for _, row := range rows {
			record := records[row.ID]
			before := len(record.Final)
			live, missing := record.observe(jobs)
			lost := missing && !live
			switch {
			case !live && !missing:
				_, _ = s.moveJob(ctx, row, registry.Finished, record)
			case lost && record.Lost && time.Since(row.ChangedAt) >= queueAbsentLimit:
				next := registry.Finished
				if item.receipts() {
					record.giveUp(row, "failed")
				} else { // It may still run, so its files stay.
					next, record.Left = registry.Ended, true
				}
				_, _ = s.moveJob(ctx, row, next, record)
			case lost != record.Lost || len(record.Final) != before:
				record.Lost = lost
				_, _ = s.moveJob(ctx, row, registry.Active, record)
			}
		}
	}
}

// receipts reports that jobs say themselves how they ended, so one that has no
// process and said nothing was killed.
func (b *tracked) receipts() bool { return b.definition["scheduler"] == "shell" }

// observe keeps the end of every member that has ended. It reports whether some
// member still runs, and whether nothing is known about some other one.
func (r *jobRecord) observe(jobs map[string]scheduler.Job) (live, missing bool) {
	for public, native := range r.Natives {
		if _, ok := r.Final[public]; ok {
			continue
		}
		job, known := jobs[native.ID]
		// A reused native ID says as much as a missing one: the job is gone.
		known = known && job.Incarnation == native.Incarnation
		switch {
		case known && scheduler.Terminal(job.State):
			if r.Final == nil {
				r.Final = map[string]scheduler.Job{}
			}
			if len(r.Lookup.Indices) == 0 {
				job = job.In(r.Lookup.Directory)
			}
			r.Final[public] = publicJob(job, public, native.Incarnation)
		case known && (job.State != "unknown" || job.Source != "shell_receipt"):
			live = true
		default:
			missing = true
		}
	}
	return live, missing
}

// giveUp records that the members nobody can tell about have failed.
func (r *jobRecord) giveUp(row registry.Job, reason string) {
	row.State = registry.Ended
	if r.Final == nil {
		r.Final = map[string]scheduler.Job{}
	}
	now := nowRFC3339()
	for _, job := range r.jobs(row, budgets{}) {
		if _, ok := r.Natives[job.NativeID]; !ok {
			for public, native := range r.Natives { // A job that never waited has its native ID.
				job.NativeID, job.Incarnation = public, native.Incarnation
			}
		}
		if _, ok := r.Final[job.NativeID]; !ok {
			job.State, job.RawState, job.FailureReason, job.EndedAt = "failed", "MOLQ_LOST", reason, &now
			r.Final[job.NativeID] = job
		}
	}
}
