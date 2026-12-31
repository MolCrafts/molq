package serve

import (
	"context"
	"fmt"
	"path"
	"reflect"
	"strings"
	"time"

	"github.com/MolCrafts/molq/lifecycle"
	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/registry"
	"github.com/MolCrafts/molq/transport"
)

const (
	// How long an open machine stays without jobs when its Cluster does not say.
	defaultIdle = 30 * time.Minute
	// How long a machine may be missing after it was asked for.
	machineSettle = 30 * time.Second
	// How long a machine that runs may refuse connections.
	reachLimit = 10 * time.Minute
	// One turn asks the lifecycle at most twice.
	machineLease = 2*lifecycle.Limit + 30*time.Second
)

// machineCheck is how often an open machine is asked for. It is a variable for tests.
var machineCheck = time.Minute

func hasLifecycle(cluster map[string]any) bool { return cluster["lifecycle"] != nil }

// machineDemand is what an open machine takes from the budgets of this machine;
// the jobs on it take nothing more.
func machineDemand(machine *registry.Machine) demand {
	capacity := capacityOf(machine)
	gpus, _ := protocol.Int(capacity["gpus"])
	cpus, _ := protocol.Int(capacity["cpus"])
	return demand{gpus: gpus, cpus: cpus}
}

// capacityOf is the size of a machine: its own, or the one its Cluster describes.
func capacityOf(machine *registry.Machine) map[string]any {
	if machine.Capacity != nil {
		return machine.Capacity
	}
	return mapValue(machine.Definition["capacity"])
}

// binding is the Transport definition that reaches a Cluster now. A Cluster
// with a lifecycle has one only while its machine is open.
func (s *Service) binding(ctx context.Context, cluster map[string]any) (map[string]any, error) {
	if !hasLifecycle(cluster) {
		return clusterTransport(cluster), nil
	}
	return s.machineAt(ctx, stringField(cluster["name"]), stringField(cluster["id"]))
}

func (s *Service) machineAt(ctx context.Context, cluster, id string) (map[string]any, error) {
	machine, err := s.Registry.Machine(ctx, id)
	if err != nil {
		return nil, storeError(err)
	}
	if machine.State != lifecycle.Open {
		return nil, protocol.Fail("TRANSPORT_UNAVAILABLE", "The machine is not open; it opens when a job is submitted", map[string]any{
			"cluster": cluster, "machine": machineState(machine), "dispatched": false,
		})
	}
	return machineBinding(machine), nil
}

// machineBinding reaches an open machine: over SSH, or with the program that the
// Cluster names, which then alone reads the connection.
func machineBinding(machine registry.Machine) map[string]any {
	binding := cloneMap(mapValue(machine.Definition["transport"]))
	if len(binding) == 0 {
		binding["kind"] = "ssh"
	}
	binding["connection"], binding["opening"] = machine.Address, fmt.Sprintf("%s-%d", machine.ID, machine.Requested)
	return binding
}

// runner is the Transport of a Cluster. It stays valid while machines come and go.
func (s *Service) runner(cluster map[string]any) transport.Transport {
	if hasLifecycle(cluster) {
		return machineTransport{service: s, cluster: stringField(cluster["name"]), id: stringField(cluster["id"])}
	}
	return transport.Create(clusterTransport(cluster))
}

// machineTransport asks where the machine is at each call, so nothing keeps the
// address of a closed one.
type machineTransport struct {
	service     *Service
	cluster, id string
}

func (m machineTransport) target(ctx context.Context) (transport.Transport, error) {
	binding, err := m.service.machineAt(ctx, m.cluster, m.id)
	if err != nil {
		return nil, err
	}
	return transport.Create(binding), nil
}

func (m machineTransport) Run(ctx context.Context, argv []string, timeout time.Duration, input []byte, hasInput bool) (transport.Result, error) {
	target, err := m.target(ctx)
	if err != nil {
		return transport.Result{}, err
	}
	return target.Run(ctx, argv, timeout, input, hasInput)
}

func (m machineTransport) Read(ctx context.Context, name string, offset, limit int) ([]byte, error) {
	target, err := m.target(ctx)
	if err != nil {
		return nil, err
	}
	return target.Read(ctx, name, offset, limit)
}

func (m machineTransport) Write(ctx context.Context, name string, data []byte, offset *int) error {
	target, err := m.target(ctx)
	if err != nil {
		return err
	}
	return target.Write(ctx, name, data, offset)
}

const closing = "closing"

// moved changes the state of a machine; "" is closed.
func moved(machine *registry.Machine, state string) *registry.Machine {
	machine.State, machine.Since, machine.Tried, machine.Checked = state, time.Now().Unix(), registry.Effort{}, 0
	switch state {
	case lifecycle.Open:
		machine.Checked = machine.Since
	case lifecycle.Opening:
		machine.Requested, machine.Address, machine.Reason = 0, nil, ""
	}
	return machine
}

func machineState(machine registry.Machine) string {
	if machine.State == "" {
		return lifecycle.Closed
	}
	return machine.State
}

// describe adds the state of the machine to a Cluster that has one, and the
// machines that are open for one job each.
func (s *Service) describe(ctx context.Context, cluster map[string]any) (map[string]any, error) {
	if !hasLifecycle(cluster) {
		return cluster, nil
	}
	machines, err := s.Registry.Machines(ctx)
	if err != nil {
		return nil, storeError(err)
	}
	value, alone := map[string]any{"state": lifecycle.Closed}, []any{}
	for _, machine := range machines {
		switch {
		case machine.ClusterID != cluster["id"]:
		case machine.ID == machine.ClusterID:
			value = machineReport(machine)
		case machine.State != "":
			item := machineReport(machine)
			item["job"] = machine.ID
			alone = append(alone, item)
		}
	}
	if len(alone) > 0 {
		value["jobs"] = alone
	}
	cluster["machine"] = value
	return cluster, nil
}

func machineReport(machine registry.Machine) map[string]any {
	value := map[string]any{"state": machineState(machine)}
	if machine.State != "" {
		value["since"] = time.Unix(machine.Since, 0).UTC().Format(time.RFC3339)
	}
	if machine.Failure != nil {
		value["error"] = machine.Failure
	}
	return value
}

// closeCluster ends the machine now instead of after its idle time. With force it
// does so whatever runs there, and with the machines of single jobs too:
// releaseMachine then ends those jobs. This is the way out when an open machine
// no longer answers.
func (s *Service) closeCluster(ctx context.Context, name string, force bool) (any, error) {
	cluster, err := s.Registry.Get(name)
	if err != nil {
		return nil, err
	}
	if !hasLifecycle(cluster) {
		return nil, protocol.Fail("INVALID_INPUT", "This Cluster has no machine that molq opens and closes", map[string]any{"cluster": name})
	}
	id := stringField(cluster["id"])
	var refused error
	turn := func(rows []registry.Job, machines []registry.Machine) registry.Turn {
		unfinished := 0
		for _, row := range rows {
			if row.Machine != id || force {
				continue
			}
			if row.State == registry.Finished {
				refused = protocol.Fail("STATE_BUSY", "The output of a finished job is being saved; close it again in a moment", nil)
				return registry.Turn{}
			}
			unfinished++
		}
		if unfinished > 0 {
			refused = protocol.Fail("CONFLICT", "The Cluster has unfinished jobs", map[string]any{"cluster": name, "unfinished": unfinished})
			return registry.Turn{}
		}
		for index := range machines {
			machine := &machines[index]
			if machine.ClusterID != id || (machine.ID != id && !force) || machine.State == "" || machine.State == closing {
				continue
			}
			if machine.BusyUntil > time.Now().Unix() {
				refused = protocol.Fail("STATE_BUSY", "The machine is being asked for right now; close it again in a moment", nil)
				continue // Another one may close meanwhile.
			}
			return registry.Turn{Machine: moved(machine, closing)}
		}
		return registry.Turn{}
	}
	for more := true; more; { // One machine a turn.
		refused = nil
		if _, more, err = s.Registry.TakeTurn(ctx, turn); err != nil {
			return nil, storeError(err)
		}
	}
	s.queue.nudge()
	if refused != nil {
		return nil, refused
	}
	return s.describe(ctx, cluster)
}

// tend talks to the lifecycle of every machine that is not closed, each in the
// background, so a slow answer holds up no other Cluster.
func (q *jobQueue) tend(ctx context.Context) {
	machines, err := q.service.Registry.Machines(ctx)
	if err != nil {
		return
	}
	for _, machine := range machines {
		now := time.Now()
		if machine.State == "" || machine.BusyUntil > now.Unix() ||
			(machine.State == lifecycle.Open && now.Sub(time.Unix(machine.Checked, 0)) < machineCheck) {
			continue
		}
		machine.BusyUntil = now.Add(machineLease).Unix()
		if stored, err := q.service.Registry.StoreMachine(ctx, &machine); err != nil || !stored {
			continue
		}
		q.calls.Go(func() {
			defer recovered("a lifecycle call", nil)
			before := machine.State
			q.service.turnMachine(ctx, &machine)
			machine.BusyUntil = 0
			storeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			_, _ = q.service.Registry.StoreMachine(storeCtx, &machine)
			if machine.State != before {
				q.service.Notify()
				q.nudge()
			}
		})
	}
}

// turnMachine brings one machine a step closer to what its state asks for.
func (s *Service) turnMachine(ctx context.Context, machine *registry.Machine) {
	definition := mapValue(machine.Definition["lifecycle"])
	life := lifecycle.Create(definition)
	var err error
	switch machine.State {
	case lifecycle.Opening:
		if machine.Requested == 0 {
			if err = life.Open(ctx, machine.ID, capacityOf(machine), machine.Image); err == nil {
				machine.Requested = time.Now().Unix()
			}
		}
	case closing:
		err = life.Close(ctx, machine.ID)
	}
	var status lifecycle.Status
	if err == nil {
		status, err = life.Status(ctx, machine.ID)
	}
	if err != nil {
		machine.Failure = asData(err)
		if machine.State == lifecycle.Opening && !protocol.Transient(err) {
			s.failWaiting(ctx, machine.ID, err)
			moved(machine, closing) // Whatever was made of it must not stay.
		}
		return
	}
	if status.State == lifecycle.Open && machineBinding(*machine)["kind"] == "ssh" {
		if err := protocol.Current().ValidateDocument(status.Connection, "#/$defs/Connection"); err != nil {
			machine.Failure = asData(protocol.Fail("TRANSPORT_UNAVAILABLE", "The lifecycle reported no SSH destination", map[string]any{"detail": err.Error()}))
			return
		}
	}
	machine.Failure, machine.Checked = nil, time.Now().Unix()
	switch {
	case machine.State == closing:
		if status.State == lifecycle.Closed {
			if machine.Address != nil {
				transport.Forget(machineBinding(*machine))
			}
			moved(machine, "")
		}
	case status.State == lifecycle.Open:
		if machine.State == lifecycle.Open && reflect.DeepEqual(machine.Address, status.Connection) {
			return
		}
		machine.Address = status.Connection
		if machine.State == lifecycle.Opening {
			start, limit := time.Now(), reachLimit
			err := usable(ctx, transport.Create(machineBinding(*machine)), machine.Image != "")
			if err == nil && machine.Image != "" {
				limit, err = furnishLimit, s.furnish(ctx, machine)
			}
			if err != nil {
				machine.Failure = asData(err)
				if ctx.Err() != nil {
					return // serve is stopping, and this was no attempt.
				}
				if machine.Tried = machine.Tried.Add(start); !later(err) || machine.Tried.Over(limit) {
					s.failWaiting(ctx, machine.ID, err)
					moved(machine, closing)
				}
				return
			}
		}
		moved(machine, lifecycle.Open)
	case status.State == lifecycle.Closed && machine.State == lifecycle.Open:
		machine.Reason = status.Reason
		moved(machine, closing) // It is lost, and releaseMachine ends its jobs.
	case status.State == lifecycle.Closed && time.Since(time.Unix(machine.Requested, 0)) > machineSettle:
		s.failWaiting(ctx, machine.ID, protocol.Fail("TRANSPORT_UNAVAILABLE", "The machine ended before it was ready", map[string]any{"reason": status.Reason}))
		moved(machine, closing)
	}
}

// usable checks that a machine which just opened answers and has what a job
// needs. Its image comes from the user, so the answer names what is missing.
func usable(ctx context.Context, machine transport.Transport, copies bool) error {
	tools := []string{"bash", "ps", "flock", "taskset", "lscpu"}
	if copies {
		tools = append(tools, "rsync")
	}
	result, err := machine.Run(ctx, append([]string{"sh", "-c", `for tool do command -v "$tool" >/dev/null || printf '%s ' "$tool"; done`,
		"sh"}, tools...), 30*time.Second, nil, false)
	if err != nil {
		return err
	}
	if missing := strings.Fields(result.Text()); result.ReturnCode != 0 || len(missing) > 0 {
		return protocol.Fail("INVALID_INPUT", "The image of the machine lacks programs that jobs need", map[string]any{"missing": missing})
	}
	return nil
}

func (s *Service) failWaiting(ctx context.Context, machine string, reason error) {
	rows, err := s.Registry.OpenJobs(ctx)
	if err != nil {
		return
	}
	for _, row := range rows {
		if row.Machine != machine || row.State != registry.Waiting {
			continue
		}
		record, _ := readJobRecord(row)
		record.finish("failed", asData(reason))
		_, _ = s.moveJob(ctx, row, registry.Ended, record)
	}
}

// lexicalProject checks a project path as text. The machine may not be open
// yet; hand checks there that the path is the physical one.
func lexicalProject(requested, scope string) (string, error) {
	requested = path.Clean(requested)
	if scope != "" && scope != "/" && requested != path.Clean(scope) && !strings.HasPrefix(requested, path.Clean(scope)+"/") {
		return "", protocol.Fail("INVALID_INPUT", "project_root is outside project_scope", nil)
	}
	return requested, nil
}
