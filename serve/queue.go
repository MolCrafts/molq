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

// queueInterval is how often serve asks about the unfinished jobs it counts,
// also when no job waits: some Schedulers (Lavas) start a job, and release its
// machine at the end, only when they are asked about it. It is a variable for
// tests.
var queueInterval = 15 * time.Second

const (
	// A submission takes at most 120 s, so a longer start lost its process.
	queueStartLimit = 3 * time.Minute
	// How long molq looks for a job whose submission has an unknown outcome.
	queueSearchLimit = 15 * time.Minute
	// How long a job may be missing from its Scheduler before its place is free.
	queueAbsentLimit = 5 * time.Minute
	// How long the ID of an ended job that waited in the queue stays valid.
	queueRetention = 30 * 24 * time.Hour
)

// budgetQueue starts waiting submissions when gpu_budget and cpu_budget allow.
type budgetQueue struct {
	service *Service
	cancel  context.CancelFunc
	done    chan struct{}
	// refresh lets one caller at a time make the native queries that free places.
	refresh sync.Mutex
	wake    chan struct{}
	calls   sync.WaitGroup // to the lifecycles of machines
}

func startQueue(s *Service) *budgetQueue {
	ctx, cancel := context.WithCancel(context.Background())
	q := &budgetQueue{service: s, cancel: cancel, done: make(chan struct{}), wake: make(chan struct{}, 1)}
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
func (q *budgetQueue) stop() {
	q.cancel()
	<-q.done
	q.calls.Wait()
}

// nudge starts the next round now.
func (q *budgetQueue) nudge() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// budget reads the file each time, so an edit needs no restart. A file that
// does not load leaves the last valid budgets in force.
func (s *Service) budget() budgets {
	if s.config == nil {
		return budgets{}
	}
	_ = s.config.Reload()
	return budgets{gpus: s.config.Budget("gpu_budget"), cpus: s.config.Budget("cpu_budget")}
}

func (q *budgetQueue) advance(ctx context.Context) {
	s := q.service
	rows, err := s.Registry.OpenQueue(ctx)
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
		row, ok, err := s.Registry.TakeTurn(ctx, func(rows []registry.QueueEntry, machines []registry.Machine) registry.Turn {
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
		unreachable[row.ClusterID] = !again
	}
	q.tend(ctx)
}

// startQueued hands one claimed entry to its Scheduler. It reports false when
// the Scheduler is out of reach, so its Cluster waits for the next round.
func (s *Service) startQueued(ctx context.Context, row registry.QueueEntry, budget budgets) bool {
	record, err := readQueueRecord(row)
	var item *budgeted
	if err == nil {
		item, err = s.budgetedCluster(row.ClusterID)
	}
	if err == nil {
		need := demand{gpus: row.GPUs, cpus: row.CPUs}
		if item.machine != nil {
			need = *item.machine
		}
		err = budget.check(need)
	}
	if err == nil {
		var release func()
		if release, err = s.acquire(ctx, row.ClusterID); err == nil {
			_, err = item.hand(ctx, row, record, true)
			release()
		}
	}
	failure, ok := err.(*protocol.Error)
	if err == nil || (ok && failure.Outcome != "not_applied") {
		return true // Started, or searched for by releasePlaces.
	}
	if ok {
		switch failure.Kind {
		case "TRANSPORT_UNAVAILABLE", "SCHEDULER_UNAVAILABLE", "STATE_BUSY":
			// Nothing was submitted: keep the place in the queue.
			record.Failure = asData(err)
			_, _ = s.moveQueued(ctx, row, registry.QueueWaiting, record)
			return false
		}
	}
	record.finish("failed", asData(err))
	_, _ = s.moveQueued(ctx, row, registry.QueueEnded, record)
	return true
}

func (s *Service) moveQueued(ctx context.Context, row registry.QueueEntry, to string, record queueRecord) (bool, error) {
	body, err := json.Marshal(record)
	if err != nil {
		return false, err
	}
	storeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return s.Registry.MoveQueued(storeCtx, row.ID, row.State, to, body)
}

func (s *Service) budgetedCluster(id string) (*budgeted, error) {
	_, item, err := s.cluster(id)
	if err != nil {
		return nil, err
	}
	wrapped, ok := item.(*budgeted)
	if !ok {
		return nil, protocol.Fail("INVALID_INPUT", "Budgets require a configuration file", nil)
	}
	return wrapped, nil
}

// releasePlaces asks the Schedulers about the jobs that hold a place and frees
// those of finished ones. A Scheduler that does not answer keeps its places.
func (s *Service) releasePlaces(ctx context.Context) {
	if s.queue == nil {
		return
	}
	if !s.queue.refresh.TryLock() {
		return // Another caller is asking; a job it finds no room for waits a round.
	}
	defer s.queue.refresh.Unlock()
	rows, err := s.Registry.OpenQueue(ctx)
	if err != nil {
		return
	}
	_ = s.Registry.PruneQueue(ctx, time.Now().Add(-queueRetention))
	groups := map[string][]registry.QueueEntry{}
	var ids []string
	for _, row := range rows {
		if row.State == registry.QueueWaiting ||
			(row.State == registry.QueueStarting && time.Since(row.ChangedAt) < queueStartLimit) {
			continue
		}
		if groups[row.ClusterID] == nil {
			ids = append(ids, row.ClusterID)
		}
		groups[row.ClusterID] = append(groups[row.ClusterID], row)
	}
	runBatches(len(ids), func(i int) { s.releaseCluster(ctx, ids[i], groups[ids[i]]) })
}

func (s *Service) releaseCluster(ctx context.Context, id string, rows []registry.QueueEntry) {
	queryCtx, cancel := context.WithTimeout(ctx, 120*time.Second)
	defer cancel()
	item, err := s.budgetedCluster(id)
	if failure, ok := err.(*protocol.Error); ok && failure.Kind == "CLUSTER_NOT_FOUND" {
		for _, row := range rows {
			record, _ := readQueueRecord(row)
			if len(record.Natives) == 0 {
				record.finish("failed", asData(err))
			}
			_, _ = s.moveQueued(ctx, row, registry.QueueEnded, record)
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
				record, _ := readQueueRecord(row)
				record.keep(row, nil, "node_failure")
				_, _ = s.moveQueued(ctx, row, registry.QueueEnded, record)
			}
			return
		}
	}
	records := map[string]queueRecord{}
	projects := map[string][]registry.QueueEntry{}
	natives := map[string][]string{}
	for _, row := range rows {
		record, err := readQueueRecord(row)
		if err != nil {
			continue
		}
		if row.State == registry.QueueStarting {
			item.find(queryCtx, row, record)
			continue
		}
		project, _ := scheduler.RunLocation(row.Directory)
		records[row.ID] = record
		projects[project] = append(projects[project], row)
		for _, native := range record.Natives {
			natives[project] = append(natives[project], native.ID)
		}
	}
	for project, rows := range projects {
		jobs, err := item.Scheduler.QueryMany(queryCtx, natives[project], project)
		if err != nil {
			return
		}
		for _, row := range rows {
			record := records[row.ID]
			done := ended(record, jobs, time.Since(row.ChangedAt))
			if item.machine != nil {
				lost := record.unknown(jobs)
				if lost != record.Lost {
					record.Lost = lost
					_, _ = s.moveQueued(ctx, row, registry.QueueActive, record)
					continue
				}
				done = done || (lost && time.Since(row.ChangedAt) >= queueAbsentLimit)
				if done {
					record.keep(row, jobs, "failed")
				}
			}
			if done {
				_, _ = s.moveQueued(ctx, row, registry.QueueEnded, record)
			}
		}
	}
}

// unknown reports a job that was killed before it could write its receipt.
func (r queueRecord) unknown(jobs map[string]scheduler.Job) bool {
	for _, native := range r.Natives {
		if job, ok := jobs[native.ID]; ok && job.Incarnation == native.Incarnation && job.State == "unknown" {
			return true
		}
	}
	return false
}

// keep records how the jobs of a machine ended. A job nobody can tell about has
// failed for the given reason.
func (r *queueRecord) keep(row registry.QueueEntry, jobs map[string]scheduler.Job, reason string) {
	row.State, r.Final = registry.QueueEnded, map[string]scheduler.Job{}
	now := nowRFC3339()
	for _, job := range r.jobs(row, budgets{}) {
		public := job.NativeID
		job.State, job.RawState, job.FailureReason, job.EndedAt = "failed", "MOLQ_LOST", reason, &now
		if native, ok := r.Natives[public]; ok {
			if known, ok := jobs[native.ID]; ok && known.Incarnation == native.Incarnation && scheduler.Terminal(known.State) {
				job = publicJob(known, public, native.Incarnation)
			}
		}
		r.Final[public] = job
	}
}

// ended reports that no member of an active entry uses its resources.
func ended(record queueRecord, jobs map[string]scheduler.Job, age time.Duration) bool {
	for _, native := range record.Natives {
		job, known := jobs[native.ID]
		// A reused native ID says as much as a missing one: the job is gone.
		if known && job.Incarnation == native.Incarnation {
			if !scheduler.Terminal(job.State) {
				return false
			}
		} else if age < queueAbsentLimit {
			return false
		}
	}
	return true
}
