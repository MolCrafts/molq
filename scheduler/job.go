// Package scheduler owns native resource, script, dependency and state mapping.
package scheduler

// Job is one native allocation observation.
type Job struct {
	NativeID         string
	Members          []Job
	FailureReason    string
	NativeDiagnostic map[string]any
	Incarnation      string
	State            string
	Source           string
	RawState         string
	ExitCode         *int
	Workdir          *string
	ProjectRoot      string
	RunID            string
	Name             *string
	StdoutPath       *string
	StderrPath       *string
	Comment          *string
	SubmittedAt      *string
	StartedAt        *string
	EndedAt          *string
	// EstimatedStartAt is the scheduler's own start forecast for a queued job.
	EstimatedStartAt *string
	// Partition, Account and QOS echo the native placement the scheduler reports.
	Partition *string
	Account   *string
	QOS       *string
}

// Terminal reports a confirmed finished state.
func Terminal(state string) bool {
	switch state {
	case "succeeded", "failed", "cancelled", "timed_out":
		return true
	default:
		return false
	}
}

func strPtr(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}
