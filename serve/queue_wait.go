package serve

import (
	"context"
	"math"
	"sort"
	"time"

	"github.com/MolCrafts/molq/scheduler"
)

// queueWait summarizes how long the target user's own jobs waited, grouped by
// native partition, account and QoS. It is derived on demand from accounting
// and the live queue; nothing is stored. The numbers are evidence for the
// caller's choice, not a molq routing decision.
func (s *Service) queueWait(ctx context.Context, params map[string]any) (any, error) {
	since, until, err := historyWindow(params)
	if err != nil {
		return nil, err
	}
	cluster, item, err := s.cluster(stringField(params["cluster"]))
	if err != nil {
		return nil, err
	}
	release, err := s.acquire(ctx, stringField(cluster["id"]))
	if err != nil {
		return nil, err
	}
	history, historyErr := item.HistoryRange(ctx, since, until)
	queue, queueErr := item.List(ctx, "")
	release()
	failures := append([]map[string]any{}, item.forgotten(since)...)
	for _, err := range []error{historyErr, queueErr} {
		if err != nil {
			failures = append(failures, asData(err))
		}
	}
	if historyErr != nil && queueErr != nil {
		return nil, historyErr
	}
	// The live queue goes first: for a job in both, its queue row is newer and
	// is the only one carrying the scheduler's start forecast.
	groups := waitGroups(append(queue, history...), since, until, time.Now().UTC())
	return map[string]any{
		"since": since.Format(time.RFC3339Nano), "until": until.Format(time.RFC3339Nano),
		"account_scope": "current_target_user", "observed_at": nowRFC3339(),
		"groups":   groups,
		"coverage": map[string]any{"complete": len(failures) == 0, "errors": failures},
	}, nil
}

type waitGroup struct {
	partition, account, qos *string
	waits                   []float64
	pending                 int
	pendingMax              float64
	nextStart               string
}

func waitGroups(jobs []scheduler.Job, since, until, now time.Time) []map[string]any {
	groups := map[string]*waitGroup{}
	seen := map[string]bool{}
	for _, job := range jobs {
		identity := job.NativeID + "\x00" + job.Incarnation
		if seen[identity] {
			continue
		}
		seen[identity] = true
		submitted, ok := stamp(job.SubmittedAt)
		if !ok {
			continue
		}
		key := textOf(job.Partition) + "\x00" + textOf(job.Account) + "\x00" + textOf(job.QOS)
		group := groups[key]
		if group == nil {
			group = &waitGroup{partition: job.Partition, account: job.Account, qos: job.QOS}
			groups[key] = group
		}
		if job.State == "queued" {
			group.pending++
			group.pendingMax = math.Max(group.pendingMax, now.Sub(submitted).Seconds())
			if forecast := textOf(job.EstimatedStartAt); forecast != "" && (group.nextStart == "" || forecast < group.nextStart) {
				group.nextStart = forecast
			}
			continue
		}
		started, ok := stamp(job.StartedAt)
		if !ok || started.Before(since) || !started.Before(until) || started.Before(submitted) {
			continue
		}
		group.waits = append(group.waits, started.Sub(submitted).Seconds())
	}
	keys := make([]string, 0, len(groups))
	for key := range groups {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	out := make([]map[string]any, 0, len(keys))
	for _, key := range keys {
		group := groups[key]
		if len(group.waits) == 0 && group.pending == 0 {
			continue
		}
		var stats, pendingMax, nextStart any
		if len(group.waits) > 0 {
			sort.Float64s(group.waits)
			stats = map[string]any{
				"median": rank(group.waits, 0.5), "p90": rank(group.waits, 0.9),
				"max": group.waits[len(group.waits)-1],
			}
		}
		if group.pending > 0 {
			pendingMax = math.Round(group.pendingMax)
		}
		if group.nextStart != "" {
			nextStart = group.nextStart
		}
		out = append(out, map[string]any{
			"partition": textValue(group.partition), "account": textValue(group.account), "qos": textValue(group.qos),
			"started": len(group.waits), "wait_seconds": stats,
			"pending": group.pending, "pending_wait_seconds_max": pendingMax,
			"next_estimated_start_at": nextStart,
		})
	}
	return out
}

// rank is the nearest-rank percentile of sorted values.
func rank(sorted []float64, fraction float64) float64 {
	index := int(math.Ceil(fraction*float64(len(sorted)))) - 1
	if index < 0 {
		index = 0
	}
	return sorted[index]
}

func stamp(value *string) (time.Time, bool) {
	if value == nil {
		return time.Time{}, false
	}
	parsed, err := time.Parse(time.RFC3339Nano, *value)
	return parsed.UTC(), err == nil
}

func textOf(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}
