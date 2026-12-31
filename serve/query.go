package serve

import (
	"context"
	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/scheduler"
	"sort"
	"time"
)

func (s *Service) many(ctx context.Context, refs []map[string]any, consistency string, params map[string]any) (map[string]any, error) {
	s.ensure()
	if consistency == "" {
		consistency = "live"
	}
	found := map[string]map[string]any{}
	var failures []map[string]any
	type scope struct{ cluster, project string }
	groups := map[scope][]map[string]any{}
	var maxAge *time.Duration
	if consistency == "bounded" {
		age := s.cacheMaxAge(params)
		maxAge = &age
	}
	for _, ref := range refs {
		if err := s.checkRef(ref); err != nil {
			return nil, err
		}
		if consistency != "live" {
			if cached := s.obs.Cached(ref, maxAge); cached != nil {
				found[RefKey(ref)] = cached
				continue
			}
		}
		if consistency == "cached" {
			failure := protocol.Fail("CACHE_MISS", "No cached observation", nil).Data()
			failures = append(failures, failure)
			found[RefKey(ref)] = Snapshot(ref, nil, failure)
			continue
		}
		key := scope{stringField(ref["cluster_id"]), stringField(ref["project_root"])}
		groups[key] = append(groups[key], ref)
	}
	ids := make([]scope, 0, len(groups))
	for id := range groups {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool {
		if ids[i].cluster == ids[j].cluster {
			return ids[i].project < ids[j].project
		}
		return ids[i].cluster < ids[j].cluster
	})
	results := make([]map[string]any, len(ids))
	runBatches(len(ids), func(i int) { results[i] = s.queryCluster(ctx, ids[i].cluster, groups[ids[i]]) })
	for _, result := range results {
		failures = append(failures, mapValue(result["coverage"])["errors"].([]map[string]any)...)
		for _, value := range result["snapshots"].([]map[string]any) {
			found[RefKey(mapValue(value["ref"]))] = value
		}
	}
	ordered := make([]map[string]any, 0, len(refs))
	for _, ref := range refs {
		ordered = append(ordered, found[RefKey(ref)])
	}
	return Collection(ordered, failures), nil
}

func unavailableSnapshots(refs []map[string]any, err error) map[string]any {
	failure := asData(err)
	values := make([]map[string]any, 0, len(refs))
	for _, ref := range refs {
		values = append(values, Snapshot(ref, nil, failure))
	}
	return Collection(values, []map[string]any{failure})
}

func (s *Service) queryCluster(ctx context.Context, id string, refs []map[string]any) map[string]any {
	jobs := s.onRecord(ctx, refs)
	var rest []map[string]any
	for _, ref := range refs {
		if _, ok := jobs[stringField(ref["native_id"])]; !ok {
			rest = append(rest, ref)
		}
	}
	var failure error
	if len(rest) > 0 {
		var asked map[string]scheduler.Job
		cluster, item, err := s.cluster(id)
		if err == nil {
			asked, err = s.sharedQuery(ctx, cluster, item, rest)
		}
		for native, job := range asked {
			jobs[native] = job
		}
		failure = err
	}
	if failure != nil && len(jobs) == 0 {
		return unavailableSnapshots(refs, failure)
	}
	values := make([]map[string]any, 0, len(refs))
	var failures []map[string]any
	if failure != nil {
		failures = append(failures, asData(failure))
	}
	for _, ref := range refs {
		job, ok := jobs[stringField(ref["native_id"])]
		if !ok && failure != nil {
			values = append(values, Snapshot(ref, nil, asData(failure)))
			continue
		}
		if ok && !matchesRef(job, ref) {
			failure := protocol.Fail("JOB_IDENTITY_MISMATCH", "Native identity no longer matches", nil).Data()
			failures = append(failures, failure)
			values = append(values, Snapshot(ref, nil, failure))
			continue
		}
		var observed *scheduler.Job
		if ok {
			observed = &job
		}
		value := Snapshot(ref, observed, nil)
		values = append(values, value)
	}
	for _, value := range values {
		s.obs.Remember(value)
	}
	return Collection(values, failures)
}

// listCluster returns the snapshots of the unfinished jobs, and what kept it from
// seeing others.
func (s *Service) listCluster(ctx context.Context, name, project, projectScope string) (map[string]any, []map[string]any, []map[string]any, error) {
	cluster, item, err := s.cluster(name)
	if err != nil {
		return nil, nil, nil, err
	}
	if project == "" && projectScope != "" {
		return nil, nil, nil, protocol.Fail("INVALID_INPUT", "project_scope requires project_root", nil)
	}
	jobs, listErr, err := s.listJobs(ctx, cluster, item, project, projectScope)
	if err != nil {
		return nil, nil, nil, err
	}
	var failures []map[string]any
	if listErr != nil {
		failures = append(failures, asData(listErr))
	}
	values := make([]map[string]any, 0, len(jobs))
	for _, job := range jobs {
		if job.Incarnation == "" {
			failures = append(failures, protocol.Fail("JOB_IDENTITY_UNVERIFIABLE", "Queue entry lacks stable native submit identity", map[string]any{"native_id": job.NativeID}).Data())
			continue
		}
		ref, err := s.ref(cluster, job)
		if err != nil {
			return nil, nil, nil, err
		}
		values = append(values, Snapshot(ref, &job, nil))
	}
	for _, value := range values {
		s.obs.Remember(value)
	}
	return cluster, values, failures, nil
}

// listJobs asks for the unfinished jobs of one project, or of all. partial says
// why some are missing from an answer that has others.
func (s *Service) listJobs(ctx context.Context, cluster map[string]any, item *tracked, project, scope string) (jobs []scheduler.Job, partial, err error) {
	release, err := s.acquire(ctx, stringField(cluster["id"]))
	if err != nil {
		return nil, nil, err
	}
	defer release()
	projects := []string{""}
	if project != "" {
		if projects, err = s.listedProjects(ctx, cluster, project, scope); err != nil {
			return nil, nil, err
		}
	}
	for _, project := range projects {
		found, err := item.List(ctx, project)
		if err != nil {
			partial = err
		}
		for _, job := range found {
			actual := job.ProjectRoot
			if job.Workdir != nil && actual == "" {
				actual, _ = scheduler.RunLocation(*job.Workdir)
			}
			if project == "" || actual == project {
				jobs = append(jobs, job)
			}
		}
	}
	if partial != nil && len(jobs) == 0 {
		return nil, nil, partial
	}
	return jobs, partial, nil
}

// listedProjects returns the paths a project may have in the records. A job with
// its own machine has the physical path on this computer; the others of such a
// Cluster have the path as it was given.
func (s *Service) listedProjects(ctx context.Context, cluster map[string]any, project, scope string) ([]string, error) {
	resolved, err := s.resolveProject(ctx, cluster, project, scope)
	if err != nil || !hasLifecycle(cluster) {
		return []string{resolved}, err
	}
	physical, err := s.resolveProject(ctx, nil, project, scope)
	if err != nil || physical == resolved {
		return []string{resolved}, nil // There need not be such a directory here.
	}
	return []string{resolved, physical}, nil
}

func (s *Service) query(ctx context.Context, method string, params map[string]any) (any, error) {
	if method == "jobs.history" && params["refs"] == nil {
		since, until, err := historyWindow(params)
		if err != nil {
			return nil, err
		}
		cluster, item, err := s.cluster(stringField(params["cluster"]))
		if err != nil {
			return nil, err
		}
		id, _ := cluster["id"].(string)
		release, err := s.acquire(ctx, id)
		if err != nil {
			return nil, err
		}
		jobs, err := item.HistoryRange(ctx, since, until)
		release()
		failures := item.forgotten(since)
		if err != nil {
			if len(jobs) == 0 {
				return nil, err
			}
			failures = append(failures, asData(err))
		}
		result := historyResult(jobs, func(job scheduler.Job) (map[string]any, error) {
			return s.ref(cluster, job)
		}, params, since, until, failures...)
		if item.onlyRecorded() {
			mapValue(result["query"])["source"] = "registry"
		}
		return result, nil
	}
	var refs []map[string]any
	if raw, ok := params["refs"].([]any); ok {
		for _, item := range raw {
			refs = append(refs, mapValue(item))
		}
	}
	var cluster map[string]any
	if name := stringField(params["cluster"]); name != "" {
		var err error
		cluster, err = s.Registry.Get(name)
		if err != nil {
			return nil, err
		}
	}
	for _, ref := range refs {
		if err := s.checkRef(ref); err != nil {
			return nil, err
		}
		if cluster != nil && ref["cluster_id"] != cluster["id"] {
			return nil, protocol.Fail("INVALID_INPUT", "JobRef belongs to another Cluster than the request names", map[string]any{"native_id": ref["native_id"]})
		}
	}
	scope := mustJSON(map[string]any{"cluster": clusterID(cluster), "refs": refKeys(refs), "project_root": params["project_root"], "project_scope": params["project_scope"]})
	var result map[string]any
	var err error
	if refs != nil && (params["project_root"] != nil || params["project_scope"] != nil) {
		return nil, protocol.Fail("INVALID_INPUT", "Explicit refs already select their projects", nil)
	}
	if refs == nil {
		if cluster == nil {
			return nil, protocol.Fail("INVALID_INPUT", "observe requires explicit refs or Cluster", nil)
		}
		result, err = s.observeCluster(ctx, cluster, string(scope), params)
	} else {
		result, err = s.many(ctx, refs, stringField(params["consistency"]), params)
	}
	if err != nil {
		return nil, err
	}
	if method != "jobs.observe" {
		return result, nil
	}
	observed := s.obs.Observe(result, string(scope), stringField(params["cursor"]))
	if changes, _ := observed["changes"].([]map[string]any); len(changes) > 0 {
		s.Notify()
	}
	if params["changes_only"] == true {
		observed["snapshots"] = []map[string]any{}
	}
	return observed, nil
}

// listPage returns the jobs of one answer. With limit or after they come in the
// order of their keys, and next_after says where the next page starts. A page
// also ends where the frame would be full.
func listPage(values, failures []map[string]any, params map[string]any) map[string]any {
	result := Collection(values, failures)
	result["next_after"] = nil
	limit, paged := protocol.Int(params["limit"])
	after := stringField(params["after"])
	if !paged && after == "" {
		return result
	}
	key := func(value map[string]any) string {
		ref := mapValue(value["ref"])
		return stringField(ref["native_id"]) + " " + stringField(ref["incarnation"])
	}
	rest := []map[string]any{}
	for _, value := range values {
		if key(value) > after {
			rest = append(rest, value)
		}
	}
	sort.Slice(rest, func(i, j int) bool { return key(rest[i]) < key(rest[j]) })
	size := 0
	for i, value := range rest {
		size += len(mustJSON(value))
		if i > 0 && (paged && i == limit || size > answerBytes) {
			rest, result["next_after"] = rest[:i], key(rest[i-1])
			break
		}
	}
	result["snapshots"] = rest
	return result
}

func (s *Service) observeCluster(ctx context.Context, cluster map[string]any, scope string, params map[string]any) (map[string]any, error) {
	_, values, failures, err := s.listCluster(ctx, stringField(cluster["id"]), stringField(params["project_root"]), stringField(params["project_scope"]))
	if err != nil {
		return nil, err
	}
	known := map[string]bool{}
	for _, value := range values {
		known[RefKey(mapValue(value["ref"]))] = true
	}
	var missing []map[string]any
	if cursor := stringField(params["cursor"]); cursor != "" {
		for identity, ref := range s.obs.Tracked(cursor, scope) {
			if !known[identity] {
				missing = append(missing, ref)
			}
		}
	}
	if len(missing) == 0 {
		return Collection(values, failures), nil
	}
	result, err := s.many(ctx, missing, stringField(params["consistency"]), params)
	if err != nil {
		return nil, err
	}
	values = append(values, result["snapshots"].([]map[string]any)...)
	failures = append(failures, mapValue(result["coverage"])["errors"].([]map[string]any)...)
	return Collection(values, failures), nil
}

func (s *Service) cacheMaxAge(params map[string]any) time.Duration {
	seconds := float64(5)
	for _, value := range []any{s.runtime()["cache_max_age"], params["max_age"]} {
		if whole, ok := protocol.Int(value); ok {
			seconds = float64(whole)
		} else if number, ok := value.(float64); ok {
			seconds = number
		}
	}
	return time.Duration(seconds * float64(time.Second))
}
