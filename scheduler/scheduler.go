package scheduler

import (
	"context"
	"fmt"
	"time"

	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/transport"
)

// OtherHost is the RawState of a Shell job in the state "unknown" that was
// started on another machine than the one that answered. It may well run.
const OtherHost = "OTHER_HOST"

// Scheduler is one native scheduler implementation.
type Scheduler interface {
	Validate(spec map[string]any) error
	Render(spec map[string]any, directory string) (string, error)
	Submit(ctx context.Context, spec map[string]any, directory string) (Job, error)
	RecoverSubmission(ctx context.Context, lookup SubmissionLookup) (Job, error)
	// QueryMany leaves out an ID that the Scheduler answered it does not know. If
	// only a part of the query failed, it returns the known jobs together with the
	// error; then a missing ID says nothing.
	QueryMany(ctx context.Context, ids []string, projectRoot string) (map[string]Job, error)
	// List returns the known jobs together with the error in the same way.
	List(ctx context.Context, projectRoot string) ([]Job, error)
	History(ctx context.Context, ids []string) (map[string]Job, error)
	HistoryRange(ctx context.Context, since, until time.Time) ([]Job, error)
	Requeue(ctx context.Context, job Job) error
	Cancel(ctx context.Context, job Job) (map[string]any, error)
	// Receipts reports that jobs themselves write down how they ended, so one
	// that has no process and wrote nothing was killed.
	Receipts() bool
}

// ProjectJobs is the project-relative directory for MolQ runs.
const ProjectJobs = ".molq/jobs"

// Create selects the destination's scheduler. Unknown names are unsupported.
func Create(cluster map[string]any, target transport.Transport) (Scheduler, error) {
	if _, ok := cluster["scheduler"].(map[string]any); ok {
		return NewProgram(target, cluster), nil
	}
	switch cluster["scheduler"] {
	case "shell":
		return NewShell(target, cluster), nil
	case "slurm":
		return NewSlurm(target, cluster), nil
	case "pbs":
		return NewPBS(target, cluster), nil
	case "lsf":
		return NewLSF(target, cluster), nil
	default:
		name := fmt.Sprint(cluster["scheduler"])
		return nil, protocol.Fail("SCHEDULER_UNSUPPORTED", "Unknown scheduler "+name, nil)
	}
}
