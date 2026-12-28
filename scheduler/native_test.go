package scheduler

import (
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/transport"
)

const pbsEnvelope = `"timestamp":1710000000,"pbs_version":"23.06.06","pbs_server":"pbs"`

func kindOf(err error) string {
	if failure, ok := err.(*protocol.Error); ok {
		return failure.Kind
	}
	return fmt.Sprint(err)
}

func slurmRow(id int, extra string) string {
	return fmt.Sprintf(`{"job_id":%d,"job_state":["RUNNING"],"submit_time":1710000000%s}`, id, extra)
}

func slurmGroup(expression string) string {
	return `{"job_id":42,"array_job_id":{"set":true,"number":42},"array_task_id":{"set":false,"number":0},"array_task_string":"` +
		expression + `","job_state":["PENDING"],"submit_time":1710000000,"current_working_directory":"/p"}`
}

// One forgotten job must not hide the others, and is simply not there.
func TestAnUnknownIDIsAbsentAndHidesNoOther(t *testing.T) {
	off := transport.Result{ReturnCode: 1, Stderr: []byte("Slurm accounting storage is disabled\n")}
	for _, test := range []struct {
		name    string
		known   string
		unknown string
		answers []any
		create  func(*fakeTransport) Scheduler
	}{
		{"slurm", "10", "11", []any{`{"jobs":[` + slurmRow(10, "") + `]}`, `{"jobs":[]}`}, func(f *fakeTransport) Scheduler { return NewSlurm(f, nil) }},
		{"slurm without accounting", "10", "11", []any{`{"jobs":[` + slurmRow(10, "") + `]}`, off, transport.Result{ReturnCode: 1, Stderr: []byte("slurm_load_jobs error: Invalid job id specified\n")}},
			func(f *fakeTransport) Scheduler { return NewSlurm(f, nil) }},
		{"pbs", "10.s", "11.s", []any{transport.Result{ReturnCode: 153, Stdout: []byte(`{` + pbsEnvelope + `,"Jobs":{"10.s":{"job_state":"R","ctime":"Sat Mar  9 16:00:00 2024"}}}`), Stderr: []byte("qstat: Unknown Job Id 11.s\n")}},
			func(f *fakeTransport) Scheduler { return NewPBS(f, nil) }},
		{"pbs with no job left", "", "11.s", []any{transport.Result{ReturnCode: 153, Stdout: []byte(`{` + pbsEnvelope + `}`), Stderr: []byte("qstat: Unknown Job Id 11.s\n")}},
			func(f *fakeTransport) Scheduler { return NewPBS(f, nil) }},
		{"lsf", "10", "11", []any{`{"COMMAND":"bjobs","JOBS":2,"RECORDS":[{"JOBID":"10","STAT":"RUN","SUBMIT_TIME":"Oct  7 10:00"},{"JOBID":"11","ERROR":"Job <11> is not found"}]}`},
			func(f *fakeTransport) Scheduler { return NewLSF(f, nil) }},
		{"lsf on stderr", "", "11", []any{transport.Result{ReturnCode: 254, Stderr: []byte("Job <11> is not found\n")}}, func(f *fakeTransport) Scheduler { return NewLSF(f, nil) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			ids := []string{test.unknown}
			if test.known != "" {
				ids = append(ids, test.known)
			}
			jobs, err := test.create(script(test.answers...)).QueryMany(t.Context(), ids, "")
			if err != nil || len(jobs) != len(ids)-1 || (test.known != "" && jobs[test.known].State != "running") {
				t.Fatalf("jobs=%v err=%v", jobs, err)
			}
		})
	}
}

func TestAFailedPartKeepsTheKnownJobs(t *testing.T) {
	refused := transport.Result{ReturnCode: 1, Stderr: []byte("sacct: error: slurm_persist_conn_open_without_init: Connection refused\n")}
	for name, test := range map[string]struct {
		answers []any
		create  func(*fakeTransport) Scheduler
	}{
		"slurm accounting is down": {[]any{`{"jobs":[` + slurmRow(10, "") + `]}`, refused}, func(f *fakeTransport) Scheduler { return NewSlurm(f, nil) }},
		"slurm row is unreadable": {[]any{`{"jobs":[` + slurmRow(10, "") + `,{"job_id":11,"job_state":[]}]}`, `{"jobs":[]}`},
			func(f *fakeTransport) Scheduler { return NewSlurm(f, nil) }},
		"slurm number was used twice": {[]any{`{"jobs":[` + slurmRow(10, "") + `]}`,
			`{"jobs":[{"job_id":11,"state":{"current":["COMPLETED"]},"time":{"submission":1}},{"job_id":11,"state":{"current":["FAILED"]},"time":{"submission":9}}]}`},
			func(f *fakeTransport) Scheduler { return NewSlurm(f, nil) }},
		"pbs": {[]any{transport.Result{ReturnCode: 1, Stdout: []byte(`{` + pbsEnvelope + `,"Jobs":{"10":{"job_state":"R","ctime":"x"}}}`), Stderr: []byte("qstat: Unauthorized Request 11\n")}},
			func(f *fakeTransport) Scheduler { return NewPBS(f, nil) }},
		"lsf": {[]any{`{"RECORDS":[{"JOBID":"10","STAT":"RUN"},{"JOBID":"11","ERROR":"LSF is busy"}]}`}, func(f *fakeTransport) Scheduler { return NewLSF(f, nil) }},
	} {
		jobs, err := test.create(script(test.answers...)).QueryMany(t.Context(), []string{"10", "11"}, "")
		if err == nil || len(jobs) != 1 || jobs["10"].State != "running" {
			t.Errorf("%s: jobs=%v err=%v", name, jobs, err)
		}
	}
}

func TestLargeQueriesAreSplit(t *testing.T) {
	ids := make([]string, 150)
	for i := range ids {
		ids[i] = fmt.Sprint(i + 1)
	}
	var sizes []int
	answer := func(chunk []string) (map[string]Job, error) {
		sizes = append(sizes, len(chunk))
		if len(chunk) > 20 || slices.Contains(chunk, "33") && len(chunk) > 1 {
			return nil, protocol.Fail("PARTIAL_FAILURE", "Command output exceeds the limit", nil)
		}
		jobs := map[string]Job{}
		for _, id := range chunk {
			jobs[id] = Job{NativeID: id}
		}
		return jobs, nil
	}
	jobs, err := inChunks(ids, queryChunk, answer)
	if err != nil || len(jobs) != len(ids) || slices.Max(sizes) != queryChunk {
		t.Fatalf("%d jobs, err=%v, sizes=%v", len(jobs), err, sizes)
	}
	calls := 0
	_, err = inChunks(ids, queryChunk, func([]string) (map[string]Job, error) {
		calls++
		return nil, protocol.Fail("TRANSPORT_UNAVAILABLE", "down", nil)
	})
	if calls != 1 || kindOf(err) != "TRANSPORT_UNAVAILABLE" {
		t.Fatalf("%d calls to a target that is down, err=%v", calls, err)
	}
}

func TestSlurmListsALongQueueByID(t *testing.T) {
	fake := script("7\n42_[0-4999%5]\n42_5000\n",
		`{"jobs":[`+slurmRow(7, "")+`,{"job_id":43,"array_job_id":42,"array_task_id":5000,"job_state":["RUNNING"],"submit_time":1710000000}]}`,
		`{"jobs":[`+slurmGroup("0-1023")+`]}`, `{"jobs":[`+slurmGroup("1024-2047")+`]}`, `{"jobs":[`+slurmGroup("2048-3071")+`]}`,
		`{"jobs":[`+slurmGroup("3072-4095")+`]}`, `{"jobs":[`+slurmGroup("4096-4999")+`]}`)
	jobs, err := NewSlurm(fake, nil).List(t.Context(), "")
	if err != nil || len(jobs) != 5002 || len(fake.calls) != 7 {
		t.Fatalf("%d jobs in %d calls, err=%v", len(jobs), len(fake.calls), err)
	}
}

func TestSlurmReadsOnlyTheAskedElementsOfAGroup(t *testing.T) {
	jobs, err := NewSlurm(script(`{"jobs":[`+slurmGroup("0-4000000:2%9")+`]}`), nil).QueryMany(t.Context(), []string{"42_2000000"}, "")
	if err != nil || len(jobs) != 1 || *jobs["42_2000000"].Workdir != "/p/2000000" {
		t.Fatalf("jobs=%v err=%v", jobs, err)
	}
	jobs, err = NewSlurm(script(`{"jobs":[`+slurmRow(7, `,"comment":7`)+`,`+slurmGroup("0,3,4,9,...")+`]}`, `{"jobs":[]}`), nil).QueryMany(t.Context(), []string{"7", "42_0"}, "")
	if err == nil || jobs["7"].State != "running" || len(jobs) != 1 {
		t.Fatalf("jobs=%v err=%v", jobs, err)
	}
}

func TestSlurmRequeuesAJobWithStateFlags(t *testing.T) {
	if err := NewSlurm(script(""), nil).Requeue(t.Context(), Job{NativeID: "42", Source: "queue", RawState: "RUNNING,CONFIGURING"}); err != nil {
		t.Fatal(err)
	}
}

func TestPriorityZeroIsNoPreference(t *testing.T) {
	spec := specWith(nil, map[string]any{"priority": 0}, nil)
	plain := specWith(nil, nil, nil)
	for name, create := range recoverable() {
		if name == "shell" {
			continue
		}
		native := create(script())
		if pbs, ok := native.(*PBS); ok {
			pbs.cluster = map[string]any{"pbs_dialect": "openpbs"}
		}
		got, err := native.Render(spec, "/p")
		want, _ := native.Render(plain, "/p")
		if err != nil || got != want {
			t.Errorf("%s: %v\n%s", name, err, got)
		}
	}
}

func TestPBSAsksTheHistoryOnlyForEndedJobs(t *testing.T) {
	ended := transport.Result{ReturnCode: 35, Stdout: []byte(`{` + pbsEnvelope + `,"Jobs":{"1":{"job_state":"R","ctime":"Sat Mar  9 16:00:00 2024"}}}`),
		Stderr: []byte("qstat: 2 Job has finished, use -x or -H to obtain historical job information\n")}
	fake := script(ended, `{`+pbsEnvelope+`,"Jobs":{"2":{"job_state":"F","Exit_status":0,"ctime":"Sat Mar  9 16:00:00 2024","stime":"Sat Mar  9 16:01:00 2024","obittime":"Sat Mar  9 16:02:00 2024"}}}`)
	jobs, err := NewPBS(fake, nil).QueryMany(t.Context(), []string{"1", "2"}, "")
	if err != nil || jobs["1"].Source != "queue" || jobs["2"].State != "succeeded" || text(jobs["2"].EndedAt) != "2024-03-09T16:02:00Z" ||
		text(jobs["2"].StartedAt) != "2024-03-09T16:01:00Z" || text(jobs["2"].SubmittedAt) != "2024-03-09T16:00:00Z" {
		t.Fatalf("jobs=%+v err=%v", jobs, err)
	}
	want := [][]string{{"env", "TZ=UTC", "qstat", "-f", "-F", "json", "1", "2"}, {"env", "TZ=UTC", "qstat", "-x", "-f", "-F", "json", "2"}}
	if !reflect.DeepEqual(fake.calls, want) {
		t.Fatalf("calls=%v", fake.calls)
	}
}

func TestPBSWithoutHistory(t *testing.T) {
	off := transport.Result{ReturnCode: 36, Stderr: []byte("qselect: PBS is not configured to maintain job history\n")}
	fake := script(off, "7\n", `{`+pbsEnvelope+`,"Jobs":{"7":{"job_state":"R","ctime":"Sat Mar  9 16:00:00 2024","Output_Path":"h:`+lostRun+`/scheduler.log"}}}`)
	job, err := NewPBS(fake, nil).RecoverSubmission(t.Context(), SubmissionLookup{Directory: lostRun})
	if err != nil || job.NativeID != "7" || text(job.StdoutPath) != lostRun+"/stdout" {
		t.Fatalf("job=%+v err=%v", job, err)
	}
	gone := transport.Result{ReturnCode: 153, Stdout: []byte(`{` + pbsEnvelope + `}`), Stderr: []byte("qstat: Unknown Job Id 7\n")}
	_, err = NewPBS(script("", "7\n", gone, gone, gone, gone), map[string]any{"pbs_dialect": "openpbs"}).Submit(t.Context(), specWith(nil, nil, nil), lostRun)
	failure, _ := err.(*protocol.Error)
	if failure == nil || failure.Kind != "OUTCOME_UNKNOWN" || !strings.Contains(fmt.Sprint(failure.Context["hint"]), "job_history_enable") {
		t.Fatalf("err=%#v", err)
	}
}

func TestPBSEnds(t *testing.T) {
	code := func(value int) *int { return &value }
	for row, want := range map[string]struct {
		state, reason string
		code          *int
	}{
		`"Exit_status":0,"substate":92`:   {"succeeded", "", code(0)},
		`"Exit_status":3,"substate":93`:   {"failed", "failed", code(3)},
		`"Exit_status":271,"substate":91`: {"cancelled", "cancelled", code(143)},
		`"Exit_status":265,"substate":93`: {"failed", "failed", code(137)},
		`"Exit_status":-29,"substate":93`: {"timed_out", "timeout", nil},
		`"Exit_status":-27,"substate":93`: {"failed", "out_of_memory", nil},
		`"substate":91`:                   {"cancelled", "cancelled", nil},
		`"substate":93`:                   {"failed", "failed", nil},
	} {
		jobs, err := parsePBS(`{"Jobs":{"5":{"job_state":"F","ctime":"Sat Mar  9 16:00:00 2024",`+row+`}}}`, "accounting")
		job := jobs["5"]
		if err != nil || job.State != want.state || job.FailureReason != want.reason || !reflect.DeepEqual(job.ExitCode, want.code) {
			t.Errorf("%s: %+v %v", row, job, err)
		}
	}
}

func TestLSFEnds(t *testing.T) {
	for reason, want := range map[string][2]string{
		"TERM_OWNER: job killed by owner": {"cancelled", "cancelled"}, "TERM_RUNLIMIT: job killed after reaching LSF run time limit": {"timed_out", "timeout"},
		"TERM_MEMLIMIT: job killed after reaching LSF memory usage limit": {"failed", "out_of_memory"}, "-": {"failed", "failed"},
	} {
		jobs, _, err := parseLSF(`{"RECORDS":[{"JOBID":"9","STAT":"EXIT","EXIT_CODE":"130","EXIT_REASON":"`+reason+`","SUBMIT_TIME":"Dec 31 10:00","START_TIME":"Dec 31 10:01","FINISH_TIME":"Jan  1 00:05 L"}]}`, time.Date(2027, 1, 1, 1, 0, 0, 0, time.UTC))
		job := jobs["9"]
		if err != nil || job.State != want[0] || job.FailureReason != want[1] || text(job.SubmittedAt) != "2026-12-31T10:00:00Z" || text(job.EndedAt) != "2027-01-01T00:05:00Z" {
			t.Errorf("%s: %+v %v", reason, job, err)
		}
	}
	jobs, _, _ := parseLSF(`{"RECORDS":[{"JOBID":"9","STAT":"PSUSP","SUBMIT_TIME":"Dec 31 10:00","START_TIME":"Jan  2 00:05 E"}]}`, time.Date(2026, 12, 31, 11, 0, 0, 0, time.UTC))
	if job := jobs["9"]; job.State != "queued" || job.StartedAt != nil || text(job.EstimatedStartAt) != "2027-01-02T00:05:00Z" {
		t.Errorf("held job = %+v", job)
	}
}

// The error says whether the job may exist all the same.
func TestSubmissionErrorsSayWhatIsKnown(t *testing.T) {
	for _, test := range []struct {
		scheduler, stderr string
		code              int
		kind              string
	}{
		{"slurm", "sbatch: error: Batch job submission failed: Socket timed out on send/recv operation", 1, "OUTCOME_UNKNOWN"},
		{"slurm", "sbatch: error: Batch job submission failed: Unable to contact slurm controller (connect failure)", 1, "SUBMISSION_REJECTED"},
		{"slurm", "sbatch: error: Batch job submission failed: Invalid account or account/partition combination specified", 1, "SUBMISSION_REJECTED"},
		{"pbs", "qsub: Batch protocol error", 183, "OUTCOME_UNKNOWN"},
		{"pbs", "qsub: Unknown queue", 170, "SUBMISSION_REJECTED"},
		{"lsf", "Failed in an LSF library call: Failed in sending/receiving a message: Connection reset by peer. Job not submitted.", 254, "OUTCOME_UNKNOWN"},
		{"lsf", "No such queue. Job not submitted.", 254, "SUBMISSION_REJECTED"},
		{"lsf", "", 137, "OUTCOME_UNKNOWN"},
	} {
		native := recoverable()[test.scheduler](script("", transport.Result{ReturnCode: test.code, Stderr: []byte(test.stderr + "\n")}))
		if pbs, ok := native.(*PBS); ok {
			pbs.cluster = map[string]any{"pbs_dialect": "openpbs"}
		}
		if _, err := native.Submit(t.Context(), specWith(nil, nil, nil), lostRun); kindOf(err) != test.kind {
			t.Errorf("%s %q (%d): %v, want %s", test.scheduler, test.stderr, test.code, err, test.kind)
		}
	}
}

func TestOneLayoutCheckForAllSchedulers(t *testing.T) {
	mpi := func(ranks, threads int) map[string]any {
		return map[string]any{"kind": "mpi", "ranks": ranks, "threads": threads}
	}
	for name, native := range map[string]Scheduler{
		"slurm": NewSlurm(script(), map[string]any{"launcher": "mpirun"}),
		"pbs":   NewPBS(script(), map[string]any{"launcher": "mpirun", "pbs_dialect": "openpbs"}),
		"lsf":   NewLSF(script(), map[string]any{"launcher": "mpirun"}),
		"shell": NewShell(script(), map[string]any{"launcher": "mpirun", "capacity": map[string]any{"cpus": 8}}),
	} {
		for label, spec := range map[string]map[string]any{
			"ranks":   specWith(map[string]any{"tasks": 2}, nil, mpi(3, 1)),
			"threads": specWith(map[string]any{"tasks": 2, "cpus_per_task": 1}, nil, mpi(2, 2)),
		} {
			if err := native.Validate(spec); kindOf(err) != "EXECUTION_RESOURCE_CONFLICT" {
				t.Errorf("%s %s: %v", name, label, err)
			}
		}
		two := specWith(nil, nil, nil)
		execution := two["execution"].(map[string]any)
		second := maps.Clone(execution["units"].([]any)[0].(map[string]any))
		second["id"] = "second"
		execution["units"] = append(execution["units"].([]any), second)
		if err := native.Validate(two); kindOf(err) != "RESOURCE_REQUEST_INVALID" {
			t.Errorf("%s two units without tasks: %v", name, err)
		}
	}
}
