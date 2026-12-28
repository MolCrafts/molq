package scheduler

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/transport"
)

const lostRun = "/p/.molq/jobs/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

func recoverable() map[string]func(*fakeTransport) Scheduler {
	return map[string]func(*fakeTransport) Scheduler{
		"slurm": func(f *fakeTransport) Scheduler { return NewSlurm(f, nil) },
		"pbs":   func(f *fakeTransport) Scheduler { return NewPBS(f, nil) },
		"lsf":   func(f *fakeTransport) Scheduler { return NewLSF(f, nil) },
		"shell": func(f *fakeTransport) Scheduler { return NewShell(f, nil) },
	}
}

// A target out of reach must not look like a Scheduler without the job.
func TestRecoveryTellsAbsentFromUnreachable(t *testing.T) {
	empty := map[string][]any{
		"slurm": {"", `{"jobs":[]}`}, "pbs": {""}, "lsf": {transport.Result{ReturnCode: 254, Stderr: []byte("No job found\n")}}, "shell": {""},
	}
	for name, create := range recoverable() {
		lookup := SubmissionLookup{Directory: lostRun, Since: time.Unix(1710000000, 0)}
		if _, err := create(script(empty[name]...)).RecoverSubmission(t.Context(), lookup); !Absent(err) {
			t.Errorf("%s: a search without a match = %v, want absent", name, err)
		}
		down := script()
		down.fail = protocol.Fail("TRANSPORT_UNAVAILABLE", "down", nil)
		if _, err := create(down).RecoverSubmission(t.Context(), lookup); err == nil || Absent(err) {
			t.Errorf("%s: an unreachable target = %v, want another error than absent", name, err)
		}
		if _, err := create(script(transport.Result{ReturnCode: 1})).RecoverSubmission(t.Context(), lookup); err == nil || Absent(err) {
			t.Errorf("%s: a failed query = %v, want another error than absent", name, err)
		}
	}
}

// An array that Slurm accepted and forgot is as absent as a single job.
func TestAForgottenSlurmArrayIsAbsent(t *testing.T) {
	fake := script()
	for range 5 { // Four looks at a job that may be new, and one that decides.
		fake.scripted = append(fake.scripted, transport.Result{ReturnCode: 1, Stderr: []byte("slurm_load_jobs error: Invalid job id specified\n")},
			transport.Result{Stdout: []byte(`{"jobs":[]}`)})
	}
	lookup := SubmissionLookup{Directory: lostRun, NativeID: "42", Indices: []int{0, 3}, Since: time.Unix(1710000000, 0)}
	if _, err := NewSlurm(fake, nil).RecoverSubmission(t.Context(), lookup); !Absent(err) {
		t.Fatalf("err = %v", err)
	}
	down := script()
	for range 2 {
		down.scripted = append(down.scripted, transport.Result{ReturnCode: 1, Stderr: []byte("Unable to contact slurm controller")})
	}
	down.scripted = append(down.scripted, down.scripted...)
	if _, err := NewSlurm(down, nil).RecoverSubmission(t.Context(), lookup); err == nil || Absent(err) {
		t.Fatalf("a silent controller: %v", err)
	}
}

// tooMuch is a target where the full history of a common name is too long.
type tooMuch struct{ *fakeTransport }

func (f tooMuch) Run(ctx context.Context, argv []string, limit time.Duration, input []byte, hasInput bool) (transport.Result, error) {
	if line := strings.Join(argv, " "); strings.Contains(line, "sacct") && strings.Contains(line, "--name=") && strings.Contains(line, "--json") {
		return transport.Result{}, protocol.Fail("PARTIAL_FAILURE", "Command output exceeds bounded frame size", nil)
	}
	return f.fakeTransport.Run(ctx, argv, limit, input, hasInput)
}

func TestSlurmFindsALostSubmissionAmongMany(t *testing.T) {
	record := `{"job_id":%d,"state":{"current":["COMPLETED"]},"time":{"submission":1710000000,"end":1710000010},"working_directory":"%s"}`
	fake := script("", "41\n42\n", `{"jobs":[`+fmt.Sprintf(record, 41, "/p/other")+","+fmt.Sprintf(record, 42, lostRun)+`]}`)
	job, err := NewSlurm(tooMuch{fake}, nil).RecoverSubmission(t.Context(), SubmissionLookup{Directory: lostRun, Since: time.Unix(1710000000, 0)})
	if err != nil || job.NativeID != "42" {
		t.Fatalf("job = %+v, %v, asked %v", job, err, fake.calls)
	}
}

func TestPBSAndLSFFindALostSubmission(t *testing.T) {
	answers := map[string]string{
		"pbs": `{"Jobs":{"7":{"job_state":"R","ctime":1710000000,"Output_Path":"host:` + lostRun + `/stdout"},` +
			`"8":{"job_state":"R","ctime":1710000000,"Output_Path":"host:/p/other/stdout"}}}`,
		"lsf": `{"RECORDS":[{"JOBID":"7","STAT":"RUN","SUBMIT_TIME":"Mar 9","EXEC_CWD":"` + lostRun + `"},` +
			`{"JOBID":"8","STAT":"RUN","SUBMIT_TIME":"Mar 9","EXEC_CWD":"/p/other"}]}`,
	}
	for name, answer := range answers {
		create := recoverable()[name]
		fake := script("7\n8\n", answer)
		job, err := create(fake).RecoverSubmission(t.Context(), SubmissionLookup{Directory: lostRun})
		if err != nil || job.NativeID != "7" {
			t.Errorf("%s: by directory = %+v, %v", name, job, err)
		}
		fake = script(answer)
		job, err = create(fake).RecoverSubmission(t.Context(), SubmissionLookup{Directory: lostRun, NativeID: "7"})
		if err != nil || job.NativeID != "7" || !strings.Contains(strings.Join(fake.calls[0], " "), "7") {
			t.Errorf("%s: by ID = %+v, %v, asked %v", name, job, err, fake.calls)
		}
	}
}
