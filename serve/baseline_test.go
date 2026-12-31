package serve

import (
	"context"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/scheduler"
)

// queueScheduler answers with what a test puts in.
type queueScheduler struct {
	scheduler.Scheduler
	list  []scheduler.Job
	known map[string]scheduler.Job
	err   error
}

func (*queueScheduler) Receipts() bool { return true }

func (s *queueScheduler) List(context.Context, string) ([]scheduler.Job, error) {
	return s.list, nil
}

func (s *queueScheduler) QueryMany(_ context.Context, ids []string, _ string) (map[string]scheduler.Job, error) {
	out := maps.Clone(s.known)
	maps.DeleteFunc(out, func(id string, _ scheduler.Job) bool { return !slices.Contains(ids, id) })
	return out, s.err
}

func (s *queueScheduler) Cancel(context.Context, scheduler.Job) (map[string]any, error) {
	return map[string]any{"outcome": "accepted"}, nil
}

func nativeJob(id, state string) scheduler.Job {
	return scheduler.Job{NativeID: id, Incarnation: "since-" + id, State: state, Source: "queue"}
}

type observer struct {
	t       *testing.T
	service *Service
	queue   *queueScheduler
	id      string
}

func newObserver(t *testing.T) observer {
	t.Helper()
	service, err := Open(filepath.Join(t.TempDir(), "registry.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { service.Close() })
	id := register(t, service, map[string]any{"name": "box", "scheduler": "shell"})
	queue := &queueScheduler{known: map[string]scheduler.Job{}}
	attach(t, service, id, queue)
	return observer{t, service, queue, id}
}

func (o observer) ref(job scheduler.Job) map[string]any {
	ref, err := o.service.ref(map[string]any{"id": o.id}, job)
	if err != nil {
		o.t.Fatal(err)
	}
	return ref
}

// observe returns the next cursor and the changes as "ID previous>state".
func (o observer) observe(params map[string]any, cursor any) (any, []string, map[string]any) {
	o.t.Helper()
	params = maps.Clone(params)
	if params == nil {
		params = map[string]any{"cluster": o.id}
	}
	if cursor != nil {
		params["cursor"] = cursor
	}
	result := call(o.t, o.service, "jobs.observe", params)
	if err := protocol.Current().ValidateResult("jobs.observe", result); err != nil {
		o.t.Fatal(err.(*protocol.Error).Context)
	}
	changes := []string{}
	for _, event := range result["changes"].([]map[string]any) {
		changes = append(changes, fmt.Sprintf("%v %v>%v", mapValue(event["ref"])["native_id"], event["previous_state"], event["state"]))
	}
	slices.Sort(changes)
	return result["cursor"], changes, result
}

func same(t *testing.T, got []string, want ...string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("changes = %q, want %q", got, want)
	}
}

func TestOneMissingJobDoesNotHideTheOthers(t *testing.T) {
	o := newObserver(t)
	o.queue.list = []scheduler.Job{nativeJob("1", "running"), nativeJob("2", "running")}
	cursor, _, _ := o.observe(nil, nil)
	o.queue.list = nil
	o.queue.known["2"] = nativeJob("2", "succeeded") // Nothing knows job 1 any more.
	cursor, changes, _ := o.observe(nil, cursor)
	same(t, changes, "2 running>succeeded")
	o.queue.list = []scheduler.Job{nativeJob("3", "queued")}
	cursor, changes, result := o.observe(nil, cursor)
	same(t, changes, "3 <nil>>queued")
	if mapValue(result["coverage"])["complete"] == true {
		t.Fatal("an absent job counts as covered")
	}
	o.queue.known["1"] = nativeJob("1", "failed") // Accounting was late.
	cursor, changes, _ = o.observe(nil, cursor)
	same(t, changes, "1 running>failed")
	_, changes, _ = o.observe(nil, cursor)
	same(t, changes)
}

func TestJobsOutOfReachReportTheirEndLater(t *testing.T) {
	o := newObserver(t)
	o.queue.list = []scheduler.Job{nativeJob("1", "running"), nativeJob("2", "running")}
	cursor, _, _ := o.observe(nil, nil)
	o.queue.list = []scheduler.Job{nativeJob("2", "running")}
	o.queue.err = protocol.Fail("TRANSPORT_UNAVAILABLE", "no route", nil)
	o.queue.list[0].State = "queued"
	cursor, changes, _ := o.observe(nil, cursor)
	same(t, changes, "2 running>queued")
	o.queue.err = nil
	o.queue.known["1"] = nativeJob("1", "succeeded")
	_, changes, _ = o.observe(nil, cursor)
	same(t, changes, "1 running>succeeded")
}

func TestAnIncompleteStartInventsNoChanges(t *testing.T) {
	o := newObserver(t)
	job := nativeJob("1", "succeeded")
	refs := map[string]any{"refs": []any{o.ref(job)}}
	o.queue.err = protocol.Fail("TRANSPORT_UNAVAILABLE", "no route", nil)
	cursor, changes, result := o.observe(refs, nil)
	same(t, changes)
	if result["resync"] != true {
		t.Fatal("the first answer is a baseline")
	}
	o.queue.err = nil
	o.queue.known["1"] = job
	_, changes, _ = o.observe(refs, cursor)
	same(t, changes)

	// A listed job counts as new when it is younger than the observer.
	partly := []map[string]any{protocol.Fail("TRANSPORT_UNAVAILABLE", "one machine is out of reach", nil).Data()}
	observe := func(cursor string, jobs ...scheduler.Job) map[string]any {
		values := []map[string]any{}
		for _, job := range jobs {
			values = append(values, Snapshot(o.ref(job), &job, nil))
		}
		return o.service.obs.Observe(Collection(values, partly), "cluster", cursor)
	}
	started := observe("", nativeJob("5", "running"))
	before, after := "2020-01-01T00:00:00Z", time.Now().Add(time.Minute).UTC().Format(time.RFC3339)
	old, young := nativeJob("6", "running"), nativeJob("7", "running")
	old.SubmittedAt, young.SubmittedAt = &before, &after
	found := observe(started["cursor"].(string), nativeJob("5", "running"), old, young)["changes"].([]map[string]any)
	if len(found) != 1 || mapValue(found[0]["ref"])["native_id"] != "7" {
		t.Fatalf("changes = %v", found)
	}
}

func TestALostAnswerIsGivenAgain(t *testing.T) {
	o := newObserver(t)
	o.queue.list = []scheduler.Job{nativeJob("1", "queued"), nativeJob("2", "queued")}
	first, _, _ := o.observe(nil, nil)
	events := o.service.Since("")["cursor"].(string)
	o.queue.list[0].State = "running"
	_, changes, _ := o.observe(nil, first) // This answer never arrives.
	same(t, changes, "1 queued>running")
	o.queue.list[1].State = "running"
	for range 2 {
		_, changes, _ = o.observe(nil, first)
		same(t, changes, "1 queued>running", "2 queued>running")
	}
	next, _, _ := o.observe(nil, first)
	next, changes, _ = o.observe(nil, next)
	same(t, changes)
	if got := len(o.service.Since(events)["events"].([]map[string]any)); got != 2 {
		t.Fatalf("subscribers got %d events for 2 changes", got)
	}
	// What is confirmed is gone, so this cursor starts anew.
	if _, _, result := o.observe(nil, first); result["resync"] != true {
		t.Fatal("a cursor from before the confirmed changes was accepted")
	}
	if _, _, result := o.observe(nil, next); result["resync"] != false {
		t.Fatal("another observer lost its baseline")
	}
}

func TestABaselineInUseSurvivesOthers(t *testing.T) {
	o := newObserver(t)
	o.queue.list = []scheduler.Job{nativeJob("1", "running")}
	cursor, _, _ := o.observe(nil, nil)
	for range 3 {
		for range maxBaselines - 1 {
			o.service.obs.Observe(Collection(nil, nil), "one shot", "")
		}
		var result map[string]any
		if cursor, _, result = o.observe(nil, cursor); result["resync"] == true {
			t.Fatal("the baseline in use was dropped first")
		}
	}
	register(t, o.service, map[string]any{"name": "unrelated", "scheduler": "shell"})
	call(t, o.service, "clusters.update", map[string]any{"cluster": "unrelated", "expected_revision": 1,
		"definition": map[string]any{"name": "renamed", "scheduler": "shell"}})
	call(t, o.service, "config.set", map[string]any{"key": "gpu_budget", "value": 4})
	o.queue.list[0].State = "queued"
	cursor, changes, _ := o.observe(nil, cursor)
	same(t, changes, "1 running>queued")

	call(t, o.service, "clusters.update", map[string]any{"cluster": o.id, "expected_revision": 1,
		"definition": map[string]any{"name": "box", "scheduler": "shell", "defaults": map[string]any{"cwd": "/x"}}})
	attach(t, o.service, o.id, o.queue)
	if _, _, result := o.observe(nil, cursor); result["resync"] != true {
		t.Fatal("the baseline of a changed cluster was kept")
	}
}

func TestAbsentJobsLeaveTheBaselineInTheEnd(t *testing.T) {
	o := newObserver(t)
	o.queue.list = []scheduler.Job{nativeJob("1", "running")}
	cursor, _, _ := o.observe(nil, nil)
	o.queue.list = nil
	cursor, _, _ = o.observe(nil, cursor)
	id, _, _ := parseCursor(cursor.(string))
	items := o.service.obs.baselines[id].items
	for identity, seen := range items {
		seen.absent = seen.absent.Add(-absentLimit)
		items[identity] = seen
	}
	cursor, _, _ = o.observe(nil, cursor)
	if _, _, result := o.observe(nil, cursor); len(result["snapshots"].([]map[string]any)) != 0 || mapValue(result["coverage"])["complete"] != true {
		t.Fatalf("still observed: %v", result)
	}
}

func manyJobs(count int) []scheduler.Job {
	jobs := make([]scheduler.Job, count)
	name := strings.Repeat("n", 300)
	for i := range jobs {
		jobs[i] = nativeJob(fmt.Sprint(i), "queued")
		jobs[i].Name = &name
	}
	return jobs
}

func TestLongQueuesFitIntoFrames(t *testing.T) {
	const frame = 1 << 20
	o := newObserver(t)
	o.queue.list = manyJobs(3000)
	seen := map[string]bool{}
	params := map[string]any{"cluster": o.id, "limit": 1024}
	pages := 0
	for next := any(""); next != nil; pages++ {
		if next != "" {
			params["after"] = next
		}
		page := call(t, o.service, "jobs.list", params)
		if err := protocol.Current().ValidateResult("jobs.list", page); err != nil {
			t.Fatal(err)
		}
		if len(mustJSON(page)) > frame {
			t.Fatal("a page exceeds the frame")
		}
		for _, value := range page["snapshots"].([]map[string]any) {
			id := stringField(mapValue(value["ref"])["native_id"])
			if seen[id] {
				t.Fatalf("job %s came twice", id)
			}
			seen[id] = true
		}
		next = page["next_after"]
	}
	if len(seen) != 3000 || pages < 3 {
		t.Fatalf("%d jobs in %d pages", len(seen), pages)
	}
	if page := call(t, o.service, "jobs.list", map[string]any{"cluster": o.id, "limit": 2}); len(page["snapshots"].([]map[string]any)) != 2 || page["next_after"] == nil {
		t.Fatalf("page = %v", page)
	}
	if all := call(t, o.service, "jobs.list", map[string]any{"cluster": o.id}); len(all["snapshots"].([]map[string]any)) != 3000 || all["next_after"] != nil {
		t.Fatal("a list without limit is not cut")
	}

	only := map[string]any{"cluster": o.id, "changes_only": true}
	cursor, _, _ := o.observe(only, nil)
	for i := range o.queue.list {
		o.queue.list[i].State = "running"
	}
	told := 0
	for pass := 0; ; pass++ {
		next, changes, result := o.observe(only, cursor)
		if len(changes) == 0 {
			break
		}
		if len(result["snapshots"].([]map[string]any)) != 0 || len(mustJSON(result)) > frame {
			t.Fatalf("answer of %d bytes", len(mustJSON(result)))
		}
		cursor, told = next, told+len(changes)
	}
	if told != 3000 {
		t.Fatalf("told %d of 3000 changes", told)
	}
}

func TestSubscribersGetLongPartsOneAfterTheOther(t *testing.T) {
	o := NewObservation(8)
	cursor := o.Since("")["cursor"].(string)
	name := strings.Repeat("n", 3000)
	values := benchmarkSnapshots(500)
	for _, value := range values {
		mapValue(value["ref"])["project_root"] = "/" + name
	}
	observer := o.Observe(Collection(nil, nil), "cluster", "")["cursor"].(string)
	o.Observe(Collection(values, nil), "cluster", observer)
	total := 0
	for {
		part := o.Since(cursor)
		if part["resync"] == true || len(mustJSON(part)) > 1<<20 {
			t.Fatalf("resync %v, %d bytes", part["resync"], len(mustJSON(part)))
		}
		if part["cursor"] == cursor {
			break
		}
		total += len(part["events"].([]map[string]any))
		cursor = part["cursor"].(string)
	}
	if total != 500 {
		t.Fatalf("got %d events", total)
	}
}

func TestRefsBelongToTheNamedCluster(t *testing.T) {
	o := newObserver(t)
	other := register(t, o.service, map[string]any{"name": "other", "scheduler": "shell"})
	job := nativeJob("1", "succeeded")
	o.queue.known["1"] = job
	for _, method := range []string{"jobs.history", "jobs.observe"} {
		params := map[string]any{"cluster": other, "refs": []any{o.ref(job)}}
		_, err := o.service.Call(method, params)
		if failure, ok := err.(*protocol.Error); !ok || failure.Kind != "INVALID_INPUT" {
			t.Errorf("%s with refs of another cluster: %#v", method, err)
		}
		params["cluster"] = "nowhere"
		_, err = o.service.Call(method, params)
		if failure, ok := err.(*protocol.Error); !ok || failure.Kind != "CLUSTER_NOT_FOUND" {
			t.Errorf("%s with an unknown cluster: %#v", method, err)
		}
		params["cluster"] = "box"
		call(t, o.service, method, params)
	}
}

func TestCancelKeyForgetsWhatWasNotApplied(t *testing.T) {
	o := newObserver(t)
	job := nativeJob("1", "running")
	params := map[string]any{"ref": o.ref(job), "request_key": "k"}
	o.queue.err = protocol.Fail("TRANSPORT_UNAVAILABLE", "no route", nil)
	if _, err := o.service.Call("jobs.cancel", params); err == nil {
		t.Fatal("cancelled without a connection")
	}
	o.queue.err = nil
	o.queue.known["1"] = job
	if got := call(t, o.service, "jobs.cancel", params); got["outcome"] != "accepted" {
		t.Fatalf("retry = %v", got)
	}
}
