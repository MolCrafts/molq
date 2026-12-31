package serve

import (
	"context"
	"sort"

	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/registry"
)

func submissionDigest(key string) string {
	if key == "" {
		return ""
	}
	return fingerprint("request_key", map[string]any{"key": key})
}

// arrayIndices returns the ordered array indices of a spec, or nil.
func arrayIndices(spec map[string]any) []int {
	var indices []int
	for _, raw := range anySlice(mapValue(mapValue(spec["scheduling"])["array"])["indices"]) {
		index, _ := protocol.Int(raw)
		indices = append(indices, index)
	}
	sort.Ints(indices)
	return indices
}

// repeated answers a submission whose request key was used before.
func repeated(params map[string]any, record jobRecord) (any, error) {
	switch {
	case record.Fingerprint != fingerprint("jobs.submit", params):
		return nil, protocol.Fail("CONFLICT", "request_key was already used for a different submission", nil)
	case record.Result != nil:
		return record.Result, nil
	case record.Failure != nil:
		return nil, fromData(record.Failure)
	}
	return nil, protocol.FailOutcome("OUTCOME_UNKNOWN", "Submission is awaiting native evidence", "unknown", map[string]any{"native_id": record.Lookup.NativeID})
}

// resumeSubmission answers a repeated submission, after looking for the job if
// nobody knows yet whether the Scheduler took it.
func (s *Service) resumeSubmission(ctx context.Context, params map[string]any, row registry.Job) (any, error) {
	record, err := readJobRecord(row)
	if err != nil {
		return nil, storeError(err)
	}
	if record.settled() || record.Fingerprint != fingerprint("jobs.submit", params) {
		return repeated(params, record)
	}
	_, item, err := s.cluster(row.ClusterID)
	if err != nil {
		return repeated(params, record)
	}
	release, err := s.acquire(ctx, row.ClusterID)
	if err != nil {
		return repeated(params, record)
	}
	defer release()
	// Another caller may have settled it while this one waited.
	if row, err = s.Registry.Job(ctx, row.ID); err != nil {
		return nil, storeError(err)
	}
	if record, err = readJobRecord(row); err != nil {
		return nil, storeError(err)
	}
	if !record.settled() {
		record, _ = item.find(ctx, row, record)
	}
	return repeated(params, record)
}
