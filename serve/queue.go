package serve

import (
	"context"
	"encoding/json"
	"sync"
	"time"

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
}

func startQueue(s *Service) *budgetQueue {
	ctx, cancel := context.WithCancel(context.Background())
	q := &budgetQueue{service: s, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(q.done)
		ticker := time.NewTicker(queueInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				q.advance(ctx)
			}
		}
	}()
	return q
}

// stop waits for a submission that is being handed to its Scheduler.
func (q *budgetQueue) stop() {
	q.cancel()
	<-q.done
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
	if err != nil || len(rows) == 0 {
		return
	}
	s.releasePlaces(ctx)
	for ctx.Err() == nil {
		budget := s.budget()
		row, ok, err := s.Registry.ClaimQueued(ctx, func(rows []registry.QueueEntry) string { return nextQueued(rows, budget) })
		if err != nil || !ok {
			break
		}
		// A started submission is finished even when serve is stopping.
		startCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 120*time.Second)
		again := s.startQueued(startCtx, row, budget)
		cancel()
		s.Notify()
		if !again {
			break
		}
	}
}

// startQueued hands one claimed entry to its Scheduler. It reports false when
// the Scheduler is out of reach, so the queue waits for the next round.
func (s *Service) startQueued(ctx context.Context, row registry.QueueEntry, budget budgets) bool {
	record, err := readQueueRecord(row)
	if err == nil {
		err = budget.check(demand{gpus: row.GPUs, cpus: row.CPUs})
	}
	var item *budgeted
	if err == nil {
		item, err = s.budgetedCluster(row.ClusterID)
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
		natives := make([]string, 0, len(record.Natives))
		for _, native := range record.Natives {
			natives = append(natives, native.ID)
		}
		jobs, err := item.Scheduler.QueryMany(queryCtx, natives, project)
		if err != nil {
			return
		}
		if ended(record, jobs, time.Since(row.ChangedAt)) {
			_, _ = s.moveQueued(ctx, row, registry.QueueEnded, record)
		}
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
