package serve

import (
	"strconv"
	"time"
)

const (
	maxBaselines = 256
	baselineLife = time.Hour // Since its last use.
	absentLimit  = time.Hour // How long a job without any record stays in a baseline.
	// answerBytes bounds the part of an answer that can be continued with a
	// cursor, so that a frame has room for the rest.
	answerBytes = 700000
)

// baselineRecord is what one observer knows. Its cursor counts the changes the
// observer was told, so an answer that got lost is asked for again with the same
// cursor, and nothing is told twice or left out.
type baselineRecord struct {
	size    int
	at      time.Time // last used
	began   time.Time
	scope   string
	known   bool // Once everything in the scope was seen; what comes later is new.
	items   map[string]seenJob
	changes []change // not confirmed yet
	told    int      // confirmed changes
}

// seenJob is the last state in which a job was really observed.
type seenJob struct {
	ref    map[string]any
	state  any
	absent time.Time // since when there is no record of it
}

type change struct {
	event map[string]any
	size  int
}

// Observe computes one scoped diff, job by job. A job that did not answer stays
// as it was last seen, and does not keep the others from being reported.
func (o *Observation) Observe(result map[string]any, scope, cursor string) map[string]any {
	now := time.Now()
	complete := mapValue(result["coverage"])["complete"] == true
	snapshots, _ := result["snapshots"].([]map[string]any)
	identities := make([]string, len(snapshots))
	for i, value := range snapshots {
		identities[i] = RefKey(mapValue(value["ref"]))
	}
	out := cloneSnapshot(result)
	id, confirmed, _ := parseCursor(cursor)
	o.mu.Lock()
	defer o.mu.Unlock()
	baseline := o.baseline(id, scope)
	resync := baseline == nil || confirmed < baseline.told || confirmed > baseline.told+len(baseline.changes)
	if resync {
		id = newHex()
		baseline = &baselineRecord{began: now, scope: scope, items: make(map[string]seenJob, len(snapshots))}
	} else {
		o.baselineBytes -= baseline.size
		baseline.changes = baseline.changes[confirmed-baseline.told:]
		baseline.told = confirmed
	}
	items := baseline.items
	for i, value := range snapshots {
		identity := identities[i]
		old, known := items[identity]
		switch value["source"] {
		case "unavailable":
			continue
		case "absent":
			if known && old.absent.IsZero() {
				old.absent = now
				items[identity] = old
			} else if known && now.Sub(old.absent) > absentLimit {
				delete(items, identity)
			}
			continue
		}
		if known && old.state == value["state"] {
			if !old.absent.IsZero() {
				old.absent = time.Time{}
				items[identity] = old
			}
			continue
		}
		seen := seenJob{ref: cloneSnapshot(mapValue(value["ref"])), state: value["state"]}
		items[identity] = seen
		if !resync && (known || baseline.known || submittedAfter(value, baseline.began)) {
			baseline.changes = append(baseline.changes, o.record(seen, old.state, value["terminal"]))
		}
	}
	baseline.known = baseline.known || complete
	baseline.at = now
	baseline.size = baseline.bytes()
	o.baselines[id] = baseline
	o.baselineBytes += baseline.size
	o.evictBaselines()

	// Events may remain in the ring after returning; expose private copies.
	changes, size := []map[string]any{}, 0
	for _, item := range baseline.changes {
		if size += item.size; size > answerBytes && len(changes) > 0 {
			break // The rest follows from the cursor of this answer.
		}
		changes = append(changes, cloneSnapshot(item.event))
	}
	out["changes"] = changes
	out["cursor"] = id + ":" + strconv.Itoa(baseline.told+len(changes))
	out["resync"] = resync
	return out
}

func submittedAfter(value map[string]any, moment time.Time) bool {
	text := stringField(value["submitted_at"])
	submitted, ok := stamp(&text)
	return ok && submitted.After(moment)
}

// record adds a change to the event ring.
func (o *Observation) record(seen seenJob, previous, terminal any) change {
	o.sequence++
	event := map[string]any{
		"cursor":      o.instance + ":" + strconv.Itoa(o.sequence),
		"observed_at": nowRFC3339(), "ref": seen.ref,
		"previous_state": previous, "state": seen.state, "terminal": terminal,
	}
	size := len(mustJSON(event))
	o.events = append(o.events, event)
	o.eventSizes = append(o.eventSizes, size)
	o.eventBytes += size
	for len(o.events) > 512 || o.eventBytes > o.maxBytes/4 {
		o.eventBytes -= o.eventSizes[0]
		o.events = o.events[1:]
		o.eventSizes = o.eventSizes[1:]
	}
	return change{event: event, size: size}
}

func (b *baselineRecord) bytes() int {
	size := len(b.scope)
	for identity := range b.items {
		size += 2 * len(identity) // The key and the ref it is made of.
	}
	for _, item := range b.changes {
		size += item.size
	}
	return size
}

// baseline returns a stored baseline of this scope, or nil.
func (o *Observation) baseline(id, scope string) *baselineRecord {
	if item := o.baselines[id]; item != nil && item.scope == scope && time.Since(item.at) <= baselineLife {
		return item
	}
	return nil
}

func (o *Observation) dropBaseline(id string) {
	if item := o.baselines[id]; item != nil {
		o.baselineBytes -= item.size
		delete(o.baselines, id)
	}
}

// evictBaselines makes room, the longest unused ones first.
func (o *Observation) evictBaselines() {
	for len(o.baselines) > maxBaselines || o.baselineBytes > o.maxBytes {
		oldest := ""
		for id, item := range o.baselines {
			if oldest == "" || item.at.Before(o.baselines[oldest].at) {
				oldest = id
			}
		}
		o.dropBaseline(oldest)
	}
}

// Tracked returns the refs a cursor stands for, by RefKey.
func (o *Observation) Tracked(cursor, scope string) map[string]map[string]any {
	id, _, _ := parseCursor(cursor)
	o.mu.Lock()
	defer o.mu.Unlock()
	out := map[string]map[string]any{}
	if item := o.baseline(id, scope); item != nil {
		for identity, seen := range item.items {
			out[identity] = cloneSnapshot(seen.ref)
		}
	}
	return out
}
