package serve

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path"
	"reflect"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/registry"
	"github.com/MolCrafts/molq/scheduler"
	"github.com/MolCrafts/molq/transport"
)

func (s *Service) ensure() {
	s.init.Do(func() {
		s.obs = NewObservation(4096)
		s.schedulers = map[string]*tracked{}
		s.locks = map[string]chan struct{}{}
		s.nativeSlots = make(chan struct{}, batchConcurrency)
		s.copySlots = make(chan struct{}, transferConcurrency)
	})
}

func (s *Service) cluster(name string) (map[string]any, *tracked, error) {
	s.ensure()
	s.mu.Lock()
	defer s.mu.Unlock()
	cluster, err := s.Registry.Get(name)
	if err != nil {
		return nil, nil, err
	}
	id, _ := cluster["id"].(string)
	item := s.schedulers[id]
	// Another process may have changed the definition in the same registry.
	if item == nil || !reflect.DeepEqual(item.definition["revision"], cluster["revision"]) {
		if item != nil {
			s.obs.Forget(id)
		}
		native, err := scheduler.Create(cluster, s.runner(cluster))
		if err != nil {
			return nil, nil, err
		}
		item = &tracked{Scheduler: native, service: s, cluster: id, definition: cluster}
		if hasLifecycle(cluster) {
			need := machineDemand(&registry.Machine{Definition: cluster})
			item.machine = &need
		}
		s.schedulers[id] = item
	}
	return cluster, item, nil
}

func (s *Service) dispatch(method string, params map[string]any) (any, error) {
	s.ensure()
	deadline := 120 * time.Second
	if method == "files.transfer" {
		if seconds, ok := protocol.Int(params["timeout_seconds"]); ok {
			deadline = time.Duration(seconds+5) * time.Second
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), deadline)
	defer cancel()
	switch method {
	case "schema.discover":
		var document any
		if err := json.Unmarshal(protocol.Current().Raw(), &document); err != nil {
			return nil, err
		}
		return document, nil
	case "clusters.list":
		clusters, err := s.Registry.List()
		for index := range clusters {
			if err == nil {
				clusters[index], err = s.describe(ctx, clusters[index])
			}
		}
		return clusters, err
	case "clusters.get":
		cluster, err := s.Registry.Get(stringField(params["cluster"]))
		if err != nil {
			return nil, err
		}
		return s.describe(ctx, cluster)
	case "clusters.close":
		return s.closeCluster(ctx, stringField(params["cluster"]), params["force"] == true)
	case "clusters.register", "clusters.update", "clusters.remove":
		return s.mutateCluster(method, params)
	case "jobs.validate", "jobs.preview", "jobs.submit":
		return s.submit(ctx, method, params)
	case "events.subscribe":
		return s.Since(stringField(params["cursor"])), nil
	case "jobs.get_many":
		refs := make([]map[string]any, 0)
		for _, item := range anySlice(params["refs"]) {
			refs = append(refs, mapValue(item))
		}
		return s.many(ctx, refs, stringField(params["consistency"]), params)
	case "jobs.get":
		result, err := s.many(ctx, []map[string]any{mapValue(params["ref"])}, stringField(params["consistency"]), params)
		if err != nil {
			return nil, err
		}
		errors, _ := mapValue(result["coverage"])["errors"].([]map[string]any)
		if len(errors) > 0 {
			return nil, fromData(errors[0])
		}
		return result, nil
	case "jobs.list":
		_, values, failures, err := s.listCluster(ctx, stringField(params["cluster"]), stringField(params["project_root"]), stringField(params["project_scope"]))
		if err != nil {
			return nil, err
		}
		return listPage(filterSnapshots(values, params), failures, params), nil
	case "jobs.observe", "jobs.history":
		return s.query(ctx, method, params)
	case "jobs.requeue":
		return s.mutateJob(ctx, mapValue(params["ref"]), true)
	case "jobs.cancel", "jobs.cancel_many":
		return s.cancel(ctx, method, params)
	case "logs.read":
		return s.logs(ctx, params)
	case "connections.authenticate":
		binding, runner, err := s.fileBinding(stringField(params["cluster"]))
		if err != nil {
			return nil, err
		}
		if hasLifecycle(binding) {
			return nil, protocol.Fail("INVALID_INPUT", "molq logs in to this machine itself; there is nothing to answer", nil)
		}
		ssh, ok := runner.(transport.SSH)
		if !ok {
			return map[string]any{"authenticated": true}, nil
		}
		err = ssh.Authenticate(ctx, stringField(params["code"]))
		return map[string]any{"authenticated": err == nil}, err
	case "files.read_many":
		return s.readMany(ctx, params)
	case "files.transfer":
		return s.transfer(ctx, params)
	case "files.stat", "files.list", "files.read", "files.write", "files.mkdir", "files.remove", "files.rename", "files.touch", "files.resolve", "files.chmod", "files.symlink":
		return s.files(ctx, method, params)
	case "jobs.queue_wait":
		return s.queueWait(ctx, params)
	case "config.get", "config.set", "presets.list", "presets.get", "presets.set", "presets.remove",
		"projects.list", "projects.set", "projects.remove":
		return s.configure(method, params)
	default:
		return nil, protocol.Fail("METHOD_NOT_FOUND", "Method is not implemented", map[string]any{"method": method})
	}
}

func (s *Service) mutateCluster(method string, params map[string]any) (any, error) {
	var definition map[string]any
	if method != "clusters.remove" {
		source := params
		if method == "clusters.update" {
			source = mapValue(params["definition"])
		}
		var err error
		definition, err = cleanDefinition(source)
		if err != nil {
			return nil, err
		}
	}
	var revision *int
	if method != "clusters.register" {
		value, ok := protocol.Int(params["expected_revision"])
		if !ok {
			return nil, protocol.Fail("INVALID_INPUT", "Cluster update requires expected_revision", nil)
		}
		revision = &value
	}
	key := ""
	if method != "clusters.register" {
		key = stringField(params["cluster"])
	}
	s.ensure()
	// Definition revisions and cached Scheduler bindings change atomically.
	s.mu.Lock()
	result, err := s.Registry.Mutate(definition, key, revision)
	if err != nil {
		s.mu.Unlock()
		return nil, err
	}
	// Only the mutated Cluster's binding is stale; other clusters keep their
	// Schedulers.
	id, _ := result["id"].(string)
	if removed, ok := result["removed"].(string); ok {
		id = removed
	}
	delete(s.schedulers, id)
	s.mu.Unlock()
	s.obs.Forget(id)
	s.Notify()
	return result, nil
}

func cleanDefinition(source map[string]any) (map[string]any, error) {
	definition := mapValue(deepCopy(source))
	if definition["transport"] == nil && !hasLifecycle(definition) {
		definition["transport"] = map[string]any{"kind": "local"}
	}
	if definition["defaults"] == nil {
		definition["defaults"] = map[string]any{}
	}
	delete(definition, "id")
	delete(definition, "revision")
	return definition, nil
}

func (s *Service) submit(ctx context.Context, method string, params map[string]any) (any, error) {
	key := stringField(params["request_key"])
	if method == "jobs.submit" && key != "" {
		if row, err := s.Registry.Requested(ctx, submissionDigest(key)); err == nil {
			return s.resumeSubmission(ctx, params, row)
		} else if !os.IsNotExist(err) {
			return nil, storeError(err)
		}
	}
	cluster, item, err := s.cluster(stringField(params["cluster"]))
	if err != nil {
		return nil, err
	}
	revision, _ := protocol.Int(cluster["revision"])
	if method == "jobs.validate" {
		spec, applied, err := s.plan(cluster, item, params)
		if err != nil {
			return nil, err
		}
		return map[string]any{"spec": spec, "cluster_revision": revision, "applied": applied}, nil
	}
	// Reject a malformed request or unknown preset before any target I/O. A
	// project binding only adds defaults the request itself overrides, so a
	// request that fails on its own fails with any binding too.
	if _, err := Normalize(mapValue(params["spec"]), nil); err != nil {
		return nil, err
	}
	defaults, _, err := s.defaultsFor(cluster, anySlice(params["presets"]))
	if err != nil {
		return nil, err
	}
	if method == "jobs.submit" && s.short(ctx, item, mapValue(params["spec"]), defaults) {
		// Before this Cluster is locked: places may be held on any Cluster.
		s.releasePlaces(ctx)
	}
	id, _ := cluster["id"].(string)
	release, err := s.acquire(ctx, id)
	if err != nil {
		return nil, err
	}
	defer release()
	where := cluster
	if len(container(mapValue(params["spec"]))) > 0 {
		where = nil // The results of a job with its own machine come to this computer.
	}
	project, err := s.resolveProject(ctx, where, stringField(params["project_root"]), stringField(params["project_scope"]))
	if err != nil {
		return nil, err
	}
	spec, applied, err := s.plan(cluster, item, params, project, stringField(params["project_root"]))
	if err != nil {
		return nil, err
	}
	runID, err := registry.NewHex()
	if err != nil {
		return nil, err
	}
	directory := path.Join(project, scheduler.ProjectJobs, runID)
	if method == "jobs.preview" {
		script, err := item.Render(spec, directory)
		if err != nil {
			return nil, err
		}
		return map[string]any{"spec": spec, "script": script, "cluster_revision": revision, "applied": applied}, nil
	}
	for _, edge := range anySlice(mapValue(spec["scheduling"])["dependencies"]) {
		ref := mapValue(mapValue(edge)["ref"])
		if err := s.checkRef(ref); err != nil {
			return nil, err
		}
		if ref["cluster_id"] != id {
			return nil, protocol.Fail("INVALID_INPUT", "Native dependencies must belong to the same Cluster", nil)
		}
		if _, err := s.identity(ctx, item, ref); err != nil {
			return nil, err
		}
	}
	current, err := s.Registry.Get(id)
	if err != nil {
		return nil, err
	}
	if currentRevision, _ := protocol.Int(current["revision"]); currentRevision != revision {
		return nil, protocol.Fail("CONFLICT", "Cluster changed before native submission", nil)
	}
	return item.submit(ctx, params, spec, directory, revision)
}

// short reports that a submission may lack room, so that it is worth asking
// which of the counted jobs have ended. The jobs of a machine wait in any case.
func (s *Service) short(ctx context.Context, item *tracked, spec, defaults map[string]any) bool {
	budget := s.budget()
	if budget == (budgets{}) || item.machine != nil {
		return false
	}
	rows, err := s.Registry.OpenJobs(ctx)
	if err != nil {
		return true
	}
	machines, err := s.Registry.Machines(ctx)
	if err != nil {
		return true
	}
	planned, err := Normalize(spec, defaults)
	return err != nil || !budget.fits(held(rows, machines), item.demand(planned))
}

// plan layers preferences under the request, then checks the allocation.
// roots are the project paths a binding may match, most canonical first.
func (s *Service) plan(cluster map[string]any, item *tracked, params map[string]any, roots ...string) (map[string]any, map[string]any, error) {
	defaults, applied, err := s.defaultsFor(cluster, anySlice(params["presets"]), roots...)
	if err != nil {
		return nil, nil, err
	}
	spec, err := Normalize(mapValue(params["spec"]), defaults)
	if err != nil {
		return nil, nil, err
	}
	item.fill(spec)
	if err := item.Validate(spec); err != nil {
		return nil, nil, err
	}
	return spec, applied, nil
}

func (s *Service) submissionResult(cluster map[string]any, job scheduler.Job, revision int, directory string) (map[string]any, error) {
	project, run := scheduler.RunLocation(directory)
	if len(job.Members) == 0 {
		job.ProjectRoot, job.RunID = project, run
		ref, err := s.ref(cluster, job)
		if err != nil {
			return nil, err
		}
		value := Snapshot(ref, &job, nil)
		s.obs.Remember(value)
		return map[string]any{"ref": ref, "snapshot": value, "cluster_revision": revision, "outcome": "accepted"}, nil
	}
	refs := make([]map[string]any, 0, len(job.Members))
	snapshots := make([]map[string]any, 0, len(job.Members))
	for _, member := range job.Members {
		member.ProjectRoot, member.RunID = project, run
		ref, err := s.ref(cluster, member)
		if err != nil {
			return nil, err
		}
		value := Snapshot(ref, &member, nil)
		s.obs.Remember(value)
		refs = append(refs, ref)
		snapshots = append(snapshots, value)
	}
	return map[string]any{"array_id": job.NativeID, "refs": refs, "snapshots": snapshots, "cluster_revision": revision, "outcome": "accepted"}, nil
}

func validProjectPath(name string) bool {
	return path.IsAbs(name) && path.Clean(name) != "/" && !strings.ContainsAny(name, "\r\n\x00")
}

func (s *Service) resolveProject(ctx context.Context, cluster map[string]any, requested, scope string) (string, error) {
	if !validProjectPath(requested) || (scope != "" && scope != "/" && !validProjectPath(scope)) {
		return "", protocol.Fail("INVALID_INPUT", "project_root must be an absolute target project directory", nil)
	}
	if hasLifecycle(cluster) {
		return lexicalProject(requested, scope)
	}
	return physicalProject(ctx, s.runner(cluster), requested, scope)
}

func physicalProject(ctx context.Context, runner transport.Transport, requested, scope string) (string, error) {
	output, err := runFileScript(ctx, runner, false, requested,
		resolvePathScript+`[ -d "$1" ] && resolve "$1" "$2"`, requested, scope)
	if err != nil {
		return "", err
	}
	resolved := strings.TrimSuffix(string(output), "\n")
	if !validProjectPath(resolved) {
		return "", protocol.Fail("FILE_UNAVAILABLE", "Cannot resolve target project directory", nil)
	}
	return resolved, nil
}

func (s *Service) ref(cluster map[string]any, job scheduler.Job) (map[string]any, error) {
	if job.Incarnation == "" {
		return nil, protocol.Fail("JOB_IDENTITY_UNVERIFIABLE", "Native submit identity evidence unavailable", map[string]any{"native_id": job.NativeID})
	}
	ref := map[string]any{
		"registry_id": s.Registry.ID, "cluster_id": cluster["id"],
		"native_id": job.NativeID, "incarnation": job.Incarnation,
	}
	project, run := job.ProjectRoot, job.RunID
	if job.Workdir != nil && run == "" {
		project, run = scheduler.RunLocation(*job.Workdir)
	}
	if project != "" && run != "" {
		ref["project_root"], ref["run_id"] = project, run
	}
	return ref, nil
}

func (s *Service) checkRef(ref map[string]any) error {
	if ref["registry_id"] != s.Registry.ID {
		return protocol.Fail("REGISTRY_MISMATCH", "JobRef belongs to a different registry", nil)
	}
	project, run := stringField(ref["project_root"]), stringField(ref["run_id"])
	if (project == "") != (run == "") || (project != "" && (!validProjectPath(project) || path.Clean(project) != project)) {
		return protocol.Fail("INVALID_INPUT", "JobRef project_root must be a canonical absolute target path", nil)
	}
	return nil
}

func (s *Service) identity(ctx context.Context, item *tracked, ref map[string]any) (scheduler.Job, error) {
	id := stringField(ref["native_id"])
	job, ok := s.onRecord(ctx, []map[string]any{ref})[id]
	if !ok {
		jobs, err := item.QueryMany(ctx, []string{id}, stringField(ref["project_root"]))
		if job, ok = jobs[id]; !ok && err != nil {
			return scheduler.Job{}, err
		}
	}
	if !ok || job.Incarnation == "" {
		return scheduler.Job{}, protocol.Fail("JOB_IDENTITY_UNVERIFIABLE", "Cannot confirm native allocation identity", nil)
	}
	if !matchesRef(job, ref) {
		return scheduler.Job{}, protocol.Fail("JOB_IDENTITY_MISMATCH", "Native ID has been reused", nil)
	}
	return job, nil
}

func matchesRef(job scheduler.Job, ref map[string]any) bool {
	if job.Incarnation != ref["incarnation"] {
		return false
	}
	if project := stringField(ref["project_root"]); project != "" && job.Workdir != nil {
		actual, run := scheduler.RunLocation(*job.Workdir)
		return actual == project && run == ref["run_id"]
	}
	return true
}

func (s *Service) logs(ctx context.Context, params map[string]any) (any, error) {
	ref := mapValue(params["ref"])
	if err := s.checkRef(ref); err != nil {
		return nil, err
	}
	cluster, item, err := s.cluster(stringField(ref["cluster_id"]))
	if err != nil {
		return nil, err
	}
	release, err := s.acquire(ctx, stringField(cluster["id"]))
	if err != nil {
		return nil, err
	}
	job, err := s.identity(ctx, item, ref)
	release()
	if err != nil {
		return nil, err
	}
	stream := stringField(params["stream"])
	if stream == "" {
		stream = "stdout"
	}
	project := stringField(ref["project_root"])
	if project == "" && (stream == "gpu" || stream == "watchdog") {
		// Only project runs have a molq run directory with watchdog files.
		return nil, protocol.Fail("FILE_UNAVAILABLE", "Watchdog files exist only for project submissions", nil)
	}
	var location string
	if project != "" && job.Workdir != nil {
		location = path.Join(*job.Workdir, stream)
	} else if stream == "stdout" && job.StdoutPath != nil {
		location = *job.StdoutPath
	} else if stream == "stderr" && job.StderrPath != nil {
		location = *job.StderrPath
	}
	if location == "" {
		if job.Workdir == nil {
			return nil, protocol.Fail("FILE_UNAVAILABLE", "Native log location unavailable", nil)
		}
		location = path.Join(*job.Workdir, stream)
	}
	offset, _ := protocol.Int(params["offset"])
	limit, ok := protocol.Int(params["limit"])
	if !ok {
		limit = 262144
	}
	row, record, err := s.recorded(ctx, job)
	if err == nil && (row.State == registry.Waiting || record.Outcome != "") {
		return nil, protocol.Fail("FILE_UNAVAILABLE", "The job has not run, so it has no output; its status says why", nil)
	}
	if err != nil { // Not submitted by this molq: the files are all there is.
		row = registry.Job{ClusterID: item.cluster, Machine: item.cluster}
	}
	wanted := limit
	limit = max(limit, utf8.UTFMax) // Room for one character at least.
	_, name, _ := strings.Cut(location, "/"+stringField(ref["run_id"])+"/")
	data, err := s.Registry.Output(ctx, row.ID, name, offset, limit)
	final := err == nil
	if errors.Is(err, os.ErrNotExist) {
		final = scheduler.Terminal(job.State)
		if data, err = s.readLog(ctx, item.runner(row), row.Machine, location, project, offset, limit); err != nil {
			// It may have been brought in while this call looked for it.
			if stored, storedErr := s.Registry.Output(ctx, row.ID, name, offset, limit); storedErr == nil {
				data, err = stored, nil
			} else if cause := record.lostOutput(job.NativeID); len(cause) > 0 {
				err = protocol.Fail("FILE_UNAVAILABLE", "The output of this job could not be saved", map[string]any{"cause": cause})
			}
		}
	}
	if err != nil {
		return nil, err
	}
	// Less than was asked for is all there is.
	return logChunk(offset, wanted, data, final && len(data) < limit), nil
}

// logChunk cuts a log where a character ends, so that the texts of all chunks
// make up the whole. It holds at least one character, however small wanted is.
// The bytes of an unfinished last character wait for the next chunk, unless the
// log ends with them. Escaped as JSON the text fits into a frame.
func logChunk(offset, wanted int, data []byte, end bool) map[string]any {
	size, escaped := 0, 0
	for size < len(data) && (end || utf8.FullRune(data[size:])) {
		char, width := utf8.DecodeRune(data[size:])
		cost := width
		if char < ' ' || char == utf8.RuneError && width == 1 || char == '\u2028' || char == '\u2029' {
			cost = 6
		} else if char == '"' || char == '\\' {
			cost = 2
		}
		if size > 0 && (size+width > wanted || escaped+cost > answerBytes) {
			break
		}
		size, escaped = size+width, escaped+cost
	}
	return map[string]any{"text": string(data[:size]), "next_offset": offset + size, "bytes_read": size}
}

func (s *Service) readLog(ctx context.Context, runner transport.Transport, machine, location, project string, offset, limit int) ([]byte, error) {
	release, err := s.acquire(ctx, machine)
	if err != nil {
		return nil, err
	}
	defer release()
	if project != "" {
		resolved, err := resolveFilePath(ctx, runner, location, project)
		if err != nil {
			return nil, err
		}
		if resolved != location {
			return nil, protocol.Fail("FILE_UNAVAILABLE", "Project log moved from its recorded location", nil)
		}
	}
	return runner.Read(ctx, location, offset, limit)
}

func nativeIDs(refs []map[string]any) []string {
	ids := make([]string, len(refs))
	for i, ref := range refs {
		ids[i] = stringField(ref["native_id"])
	}
	return ids
}

func clusterID(cluster map[string]any) any {
	if cluster == nil {
		return nil
	}
	return cluster["id"]
}

func refKeys(refs []map[string]any) any {
	if refs == nil {
		return nil
	}
	keys := make([]string, len(refs))
	for i, ref := range refs {
		keys[i] = RefKey(ref)
	}
	return keys
}

func fromData(data map[string]any) error {
	context, _ := data["context"].(map[string]any)
	outcome, _ := data["outcome"].(string)
	return protocol.FailOutcome(stringField(data["kind"]), stringField(data["message"]), outcome, context)
}

func anySlice(value any) []any {
	items, _ := value.([]any)
	return items
}
