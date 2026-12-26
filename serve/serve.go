// Package serve is the only molq business process.
package serve

import (
	"fmt"
	"os"
	"runtime/debug"
	"sync"

	"github.com/MolCrafts/molq/config"
	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/registry"
	"github.com/MolCrafts/molq/scheduler"
)

// Service answers public RPC methods for one registry.
type Service struct {
	Registry     *registry.Registry
	ID           string
	mu           sync.Mutex
	init         sync.Once
	obs          *Observation
	schedulers   map[string]scheduler.Scheduler
	locks        map[string]chan struct{}
	nativeSlots  chan struct{}
	listeners    map[chan struct{}]struct{}
	config       *config.Store
	operations   map[string]*remembered
	queryFlights map[string]*queryFlight
	queryActive  int
	queue        *budgetQueue
}

// UseConfig loads the serve-owned settings file. An empty path leaves settings unset.
func (s *Service) UseConfig(path string) error {
	if path == "" {
		return nil
	}
	store, err := config.Open(path)
	if err != nil {
		return err
	}
	s.config = store
	s.ensure()
	s.obs.SetMaxEntries(store.Entries(4096))
	s.queue = startQueue(s)
	return nil
}

// Open prepares a serve process for a registry path.
func Open(registryPath string) (*Service, error) {
	reg, err := registry.Open(registryPath)
	if err != nil {
		return nil, err
	}
	id, err := registry.NewHex()
	if err != nil {
		_ = reg.Close()
		return nil, err
	}
	return &Service{Registry: reg, ID: id}, nil
}

// Notify wakes every event subscriber.
func (s *Service) Notify() {
	s.ensure()
	s.mu.Lock()
	defer s.mu.Unlock()
	for listener := range s.listeners {
		select {
		case listener <- struct{}{}:
		default:
		}
	}
}

// Listen returns a private wakeup channel. The returned function removes it.
func (s *Service) Listen() (<-chan struct{}, func()) {
	s.ensure()
	listener := make(chan struct{}, 8)
	s.mu.Lock()
	if s.listeners == nil {
		s.listeners = map[chan struct{}]struct{}{}
	}
	s.listeners[listener] = struct{}{}
	s.mu.Unlock()
	return listener, func() {
		s.mu.Lock()
		if _, ok := s.listeners[listener]; ok {
			delete(s.listeners, listener)
			close(listener)
		}
		s.mu.Unlock()
	}
}

// Since reads the event ring.
func (s *Service) Since(cursor string) map[string]any {
	s.ensure()
	return s.obs.Since(cursor)
}

// Close releases resources owned by this process.
func (s *Service) Close() error {
	if s.queue != nil {
		s.queue.stop()
	}
	s.mu.Lock()
	for _, flight := range s.queryFlights {
		flight.cancel()
	}
	s.mu.Unlock()
	return s.Registry.Close()
}

// Call validates and executes one public method.
func (s *Service) Call(method string, params map[string]any) (any, error) {
	contract := protocol.Current()
	if err := contract.Validate(method, params); err != nil {
		return nil, err
	}
	return s.callDeduped(method, params)
}

func (s *Service) invoke(method string, params map[string]any) (result any, err error) {
	defer recovered("call "+method, func(failure error) { result, err = nil, failure })
	contract := protocol.Current()
	if method == "molq.hello" {
		return hello{
			Release:    contract.Release(),
			RegistryID: s.Registry.ID,
			InstanceID: s.ID,
			Methods:    contract.Methods(),
			Limits:     limits{MaxFrameBytes: 1048576, BatchSize: 128},
		}, nil
	}
	return s.dispatch(method, params)
}

type limits struct {
	MaxFrameBytes int `json:"max_frame_bytes"`
	BatchSize     int `json:"batch_size"`
}

type hello struct {
	Release    string   `json:"release"`
	RegistryID string   `json:"registry_id"`
	InstanceID string   `json:"runtime_instance_id"`
	Methods    []string `json:"methods"`
	Limits     limits   `json:"limits"`
}

// recovered keeps a programming error in one call or one background turn from
// ending serve, which every Cluster depends on. Use it with defer.
func recovered(where string, report func(error)) {
	cause := recover()
	if cause == nil {
		return
	}
	fmt.Fprintf(os.Stderr, "molq serve: panic in %s: %v\n%s", where, cause, debug.Stack())
	if report != nil {
		report(protocol.FailOutcome("INTERNAL_ERROR", "Serve operation failed; consult serve diagnostics", "unknown", nil))
	}
}
