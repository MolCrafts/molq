package scheduler

import (
	"context"
	"testing"
)

func text(value *string) string {
	if value == nil {
		return "<nil>"
	}
	return *value
}

// 1710000000 is 2024-03-09T16:00:00Z.
func TestSlurmPlacementAndStartTimes(t *testing.T) {
	for _, test := range []struct {
		name, source, row                           string
		started, estimated, partition, account, qos string
	}{
		{"pending forecast is not a start", "queue",
			`"job_state":["PENDING"],"submit_time":1710000000,"start_time":1710003600,"partition":"gpu","account":"chem","qos":"normal"`,
			"<nil>", "2024-03-09T17:00:00Z", "gpu", "chem", "normal"},
		{"running keeps start", "queue",
			`"job_state":["RUNNING"],"submit_time":1710000000,"start_time":1710000060`,
			"2024-03-09T16:01:00Z", "<nil>", "<nil>", "<nil>", "<nil>"},
		{"configuring already holds nodes", "queue",
			`"job_state":["CONFIGURING"],"submit_time":1710000000,"start_time":1710000060`,
			"2024-03-09T16:01:00Z", "<nil>", "<nil>", "<nil>", "<nil>"},
		{"accounting", "accounting",
			`"state":{"current":["COMPLETED"]},"partition":"gpu","account":"chem","qos":"high","time":{"submission":1710000000,"start":1710000600,"end":1710000700}`,
			"2024-03-09T16:10:00Z", "<nil>", "gpu", "chem", "high"},
	} {
		t.Run(test.name, func(t *testing.T) {
			jobs, err := parseSlurmJobs(`{"jobs":[{"job_id":"7",`+test.row+`}],"errors":[],"warnings":[]}`, test.source, everyElement)
			if err != nil {
				t.Fatal(err)
			}
			job := jobs[0]
			got := []string{text(job.StartedAt), text(job.EstimatedStartAt), text(job.Partition), text(job.Account), text(job.QOS)}
			want := []string{test.started, test.estimated, test.partition, test.account, test.qos}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("started/estimated/partition/account/qos = %v, want %v", got, want)
				}
			}
		})
	}
}

func TestPBSPlacementAndForecast(t *testing.T) {
	body := `{"Jobs":{"5.host":{"job_state":"Q","ctime":1710000000,"stime":1710000500,"queue":"workq",` +
		`"Account_Name":"chem","estimated":{"start_time":1710003600}}}}`
	jobs, err := parsePBS(body, "queue")
	if err != nil {
		t.Fatal(err)
	}
	job := jobs["5.host"]
	if job.StartedAt != nil || text(job.EstimatedStartAt) != "2024-03-09T17:00:00Z" || text(job.Partition) != "workq" || text(job.Account) != "chem" {
		t.Fatalf("job=%+v", job)
	}
}

func TestLSFPlacement(t *testing.T) {
	fake := script(`{"RECORDS":[{"JOBID":"11","STAT":"PEND","SUBMIT_TIME":"Oct 7 10:00","QUEUE":"short","PROJ_NAME":"chem"}]}`)
	jobs, err := NewLSF(fake, map[string]any{}).QueryMany(context.Background(), []string{"11"}, "")
	if err != nil {
		t.Fatal(err)
	}
	if text(jobs["11"].Partition) != "short" || text(jobs["11"].Account) != "chem" {
		t.Fatalf("%+v", jobs["11"])
	}
}
