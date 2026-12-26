package serve

import (
	"context"
	"os"
	"path"
	"strings"
	"time"

	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/registry"
	"github.com/MolCrafts/molq/scheduler"
	"github.com/MolCrafts/molq/transport"
)

const (
	// One copy to or from the machine of a job; an interrupted one goes on where
	// it stopped.
	copyLimit = 10 * time.Minute
	// How long the machine of a job may take to get its files.
	furnishLimit = time.Hour
)

// jobMachine describes the machine that is opened for one job, in the image the
// job names. Only the lifecycle knows what such an image is.
type jobMachine struct {
	Image    string         `json:"image"`
	Capacity map[string]any `json:"capacity"`
	Mounts   []jobMount     `json:"mounts,omitempty"`
}

// jobMount is a file or directory of this computer that is copied to the machine.
type jobMount struct {
	Source string `json:"source"`
	Target string `json:"target"`
}

func container(spec map[string]any) map[string]any {
	return mapValue(mapValue(spec["execution"])["container"])
}

// fill gives a job with its own image the whole size of the Cluster's machine,
// as far as the job does not say what it needs.
func (b *tracked) fill(spec map[string]any) {
	if len(container(spec)) == 0 || b.machine == nil {
		return
	}
	resources, whole := mapValue(spec["resources"]), mapValue(b.definition["capacity"])
	if len(resources) == 0 && whole["gpus"] != nil {
		resources["accelerators"] = []any{map[string]any{"kind": "gpu", "quantity": whole["gpus"], "scope": "per_node"}}
	}
	if resources["cpus_per_task"] == nil && resources["tasks"] == nil {
		resources["cpus_per_task"] = whole["cpus"]
	}
	if resources["memory_bytes"] == nil && whole["memory_bytes"] != nil {
		resources["memory_bytes"] = whole["memory_bytes"]
	}
	spec["resources"] = resources
}

// describeMachine reads what a filled spec wants opened, or nil.
func (b *tracked) describeMachine(spec map[string]any) (*jobMachine, error) {
	wanted := container(spec)
	if len(wanted) == 0 {
		return nil, nil
	}
	need := demandOf(spec)
	capacity := cloneMap(mapValue(b.definition["capacity"]))
	delete(capacity, "gpus")
	capacity["cpus"] = need.cpus
	if need.gpus > 0 {
		capacity["gpus"] = need.gpus
	}
	if memory := mapValue(spec["resources"])["memory_bytes"]; memory != nil {
		capacity["memory_bytes"] = memory
	}
	out := &jobMachine{Image: stringField(wanted["image"]), Capacity: capacity}
	for _, raw := range anySlice(wanted["mounts"]) {
		item := jobMount{Source: path.Clean(stringField(mapValue(raw)["source"])), Target: path.Clean(stringField(mapValue(raw)["target"]))}
		if _, err := os.Stat(item.Source); err != nil {
			return nil, protocol.Fail("INVALID_INPUT", "A mount source does not exist where molq serve runs", map[string]any{"source": item.Source})
		}
		if item.Target == "/" {
			return nil, protocol.Fail("INVALID_INPUT", "A mount cannot replace the root directory", nil)
		}
		out.Mounts = append(out.Mounts, item)
	}
	return out, nil
}

// at is the Scheduler of the machine a job runs on.
func (b *tracked) at(row registry.Job, record jobRecord) scheduler.Scheduler {
	if !row.Alone() || record.Machine == nil {
		return b.Scheduler
	}
	definition := cloneMap(b.definition)
	definition["capacity"] = record.Machine.Capacity
	item, err := scheduler.Create(definition, b.runner(row))
	if err != nil {
		return b.Scheduler // Create accepted the same name before.
	}
	return item
}

// runner reaches the files of a job. Those of a job with its own machine are on
// this computer once it has ended.
func (b *tracked) runner(row registry.Job) transport.Transport {
	switch {
	case !row.Alone():
		return b.service.runner(b.definition)
	case row.State == registry.Ended:
		return transport.Local{}
	}
	return machineTransport{service: b.service, cluster: stringField(b.definition["name"]), id: row.Machine}
}

// furnish puts the project directory and the mounts of its job on a machine that
// just opened. It may be repeated.
func (s *Service) furnish(ctx context.Context, machine *registry.Machine) error {
	row, err := s.Registry.Job(ctx, machine.ID)
	if err != nil {
		return storeError(err)
	}
	record, err := readJobRecord(row)
	if err != nil || record.Machine == nil {
		return nil // The job ended meanwhile, and the queue closes the machine.
	}
	// Nobody else may think that this call was lost.
	machine.BusyUntil = time.Now().Add(time.Duration(len(record.Machine.Mounts)+1)*copyLimit + time.Minute).Unix()
	if stored, err := s.Registry.StoreMachine(ctx, machine); err != nil || !stored {
		return protocol.Fail("STATE_BUSY", "Another process changed this machine", nil)
	}
	binding := machineBinding(*machine)
	project, _ := scheduler.RunLocation(row.Directory)
	folders := []string{project}
	for _, item := range record.Machine.Mounts {
		folders = append(folders, path.Dir(item.Target))
	}
	if _, err := runFileScript(ctx, transport.Create(binding), true, project, `mkdir -p -- "$@"`, folders...); err != nil {
		return err
	}
	for _, item := range record.Machine.Mounts {
		source, target := item.Source, item.Target
		if info, err := os.Stat(source); err != nil {
			return protocol.Fail("INVALID_INPUT", "A mount source is gone", map[string]any{"source": source})
		} else if info.IsDir() {
			source, target = source+"/", target+"/"
		}
		if err := s.copy(ctx, location{transport: map[string]any{"kind": "local"}, path: source},
			location{transport: binding, path: target}); err != nil {
			return err
		}
	}
	return nil
}

// copy runs rsync between this computer and a machine.
func (s *Service) copy(ctx context.Context, source, destination location, options ...string) error {
	runner, rsh, operands, err := transferRoute([]location{source}, destination)
	if err != nil {
		return err
	}
	args := append(append([]string{"rsync", "-rlpt", "--partial"}, options...), rsh...)
	result, err := runner.Run(ctx, append(append(args, "--"), operands...), copyLimit, nil, false)
	if err != nil || result.ReturnCode == 0 {
		return err
	}
	kind := "FILE_UNAVAILABLE"
	switch result.ReturnCode {
	case 10, 12, 30, 35, 255: // The connection, not the files.
		kind = "TRANSPORT_UNAVAILABLE"
	}
	return protocol.Fail(kind, "Cannot copy between this computer and the machine of a job", map[string]any{
		"source": source.path, "destination": destination.path, "returncode": result.ReturnCode,
		"stderr": strings.ToValidUTF8(string(result.Stderr[max(0, len(result.Stderr)-1024):]), "\uFFFD"),
	})
}

// fetch brings what a job wrote into its run directory to the same path on this
// computer, before its machine closes. molq's own files stay behind, except the
// ones that are too large for the registry.
func (b *tracked) fetch(ctx context.Context, row registry.Job, large []string) error {
	binding, err := b.service.machineAt(ctx, stringField(b.definition["name"]), row.Machine)
	if err != nil {
		return err
	}
	// The job wrote these files: a link of its must not lead out of them.
	options := []string{"--safe-links"}
	for _, name := range large {
		options = append(options, "--include=/"+path.Clean(name))
	}
	for _, name := range strings.Fields(ownFiles) {
		options = append(options, "--exclude=/"+name)
	}
	if err := os.MkdirAll(row.Directory, 0o755); err != nil {
		return protocol.Fail("FILE_UNAVAILABLE", "Cannot create the run directory on this computer", map[string]any{"path": row.Directory, "detail": err.Error()})
	}
	err = b.service.copy(ctx, location{transport: binding, path: row.Directory + "/"},
		location{transport: map[string]any{"kind": "local"}, path: row.Directory + "/"}, options...)
	for folder, count := row.Directory, 0; count < 3; count++ { // Without files, no directories.
		if os.Remove(folder) != nil {
			break
		}
		folder = path.Dir(folder)
	}
	return err
}

// ends is how the members of the job ended, as others may see it.
func (r jobRecord) ends(row registry.Job) map[string]scheduler.Job {
	out := map[string]scheduler.Job{}
	for id, job := range r.Final {
		out[id] = shown(row, job)
	}
	return out
}

// shown is a job as others may see it. The results of one with its own machine
// are not here before they have been fetched, so until then it runs.
func shown(row registry.Job, job scheduler.Job) scheduler.Job {
	if row.Alone() && row.State != registry.Ended && scheduler.Terminal(job.State) {
		job.State, job.RawState, job.FailureReason, job.ExitCode, job.EndedAt = "running", "MOLQ_FETCHING", "", nil, nil
	}
	return job
}
