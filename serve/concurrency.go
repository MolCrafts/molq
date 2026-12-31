package serve

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/MolCrafts/molq/protocol"
)

// At most eight native Cluster operations run concurrently in one serve process.
// Batch workers are finite and disappear as soon as their request finishes.
const batchConcurrency = 8

// Copies may take an hour, so they have places of their own.
const transferConcurrency = 4

func runBatches(count int, execute func(int)) {
	var next atomic.Int64
	var workers sync.WaitGroup
	var failure atomic.Pointer[any]
	for range min(count, batchConcurrency) {
		workers.Go(func() {
			defer func() {
				if cause := recover(); cause != nil {
					failure.Store(&cause)
				}
			}()
			for {
				index := int(next.Add(1)) - 1
				if index >= count {
					return
				}
				execute(index)
			}
		})
	}
	workers.Wait()
	if cause := failure.Load(); cause != nil {
		panic(*cause) // In the caller, which reports it.
	}
}

func (s *Service) acquire(ctx context.Context, id string) (func(), error) {
	s.ensure()
	return s.enter(ctx, id, id, s.nativeSlots)
}

// enter waits for the gate that admits one operation at a time, and then for a
// free slot. An empty key names no gate.
func (s *Service) enter(ctx context.Context, id, key string, slots chan struct{}) (func(), error) {
	failure := func() error {
		return protocol.Fail("TRANSPORT_UNAVAILABLE", "Cluster operation cancelled before native dispatch", map[string]any{
			"cluster_id": id, "dispatched": false,
		})
	}
	if ctx.Err() != nil {
		return nil, failure()
	}
	s.mu.Lock()
	gate := s.locks[key]
	if gate == nil {
		gate = make(chan struct{}, 1)
		if key != "" {
			s.locks[key] = gate
		}
	}
	s.mu.Unlock()
	select {
	case gate <- struct{}{}:
	case <-ctx.Done():
		return nil, failure()
	}
	select {
	case slots <- struct{}{}:
	case <-ctx.Done():
		<-gate
		return nil, failure()
	}
	release := func() {
		<-slots
		<-gate
	}
	if ctx.Err() != nil {
		release()
		return nil, failure()
	}
	return release, nil
}
