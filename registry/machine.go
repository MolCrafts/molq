package registry

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"
)

// Machine is the one computer behind a Cluster with a lifecycle. An empty State
// means that it is closed; the Cluster itself stays registered. Only the queue
// changes it, so an open machine and the jobs that need it are decided together.
type Machine struct {
	ClusterID  string         `json:"-"`
	Definition map[string]any `json:"-"`
	// LastEnd is when the last job of the Cluster ended, or zero.
	LastEnd time.Time `json:"-"`

	State string `json:"state"` // opening, open or closing
	Since int64  `json:"since"`
	// Requested is when the lifecycle accepted the request to open it. It tells
	// one opening of the machine from the next.
	Requested int64 `json:"requested,omitempty"`
	// Reported is when the lifecycle first called it open, while molq cannot
	// use it yet.
	Reported int64 `json:"reported,omitempty"`
	// Checked is when the lifecycle last answered.
	Checked int64 `json:"checked,omitempty"`
	// BusyUntil keeps every other caller away while one talks to the lifecycle.
	BusyUntil int64          `json:"busy_until,omitempty"`
	Address   map[string]any `json:"address,omitempty"`
	Failure   map[string]any `json:"failure,omitempty"`

	stored sql.NullString // the text this value was read from
}

const machineColumns = `SELECT id, definition, machine,
	(SELECT COALESCE(MAX(changed_at), 0) FROM job_queue WHERE cluster_id=clusters.id AND state='ended') FROM clusters`

func machineRows(ctx context.Context, db queryer, where string, args ...any) ([]Machine, error) {
	rows, err := db.QueryContext(ctx, machineColumns+" WHERE "+where, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Machine
	for rows.Next() {
		var item Machine
		var definition string
		var stored sql.NullString
		var ended int64
		if err := rows.Scan(&item.ClusterID, &definition, &stored, &ended); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(definition), &item.Definition); err != nil || item.Definition["lifecycle"] == nil {
			continue
		}
		if stored.Valid {
			if err := json.Unmarshal([]byte(stored.String), &item); err != nil {
				return nil, err
			}
		}
		item.stored = stored
		if ended > 0 {
			item.LastEnd = time.Unix(ended, 0)
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

// Machines returns the machine of every Cluster that has a lifecycle.
func (r *Registry) Machines(ctx context.Context) ([]Machine, error) {
	return machineRows(ctx, r.db, "1")
}

// Machine returns the machine of one Cluster, closed if it has none.
func (r *Registry) Machine(ctx context.Context, cluster string) (Machine, error) {
	items, err := machineRows(ctx, r.db, "id=?", cluster)
	if err != nil || len(items) == 0 {
		return Machine{ClusterID: cluster}, err
	}
	return items[0], nil
}

type execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// StoreMachine replaces the machine if nobody changed it since it was read.
func (r *Registry) StoreMachine(ctx context.Context, item *Machine) (bool, error) {
	return storeMachine(ctx, r.db, item)
}

func storeMachine(ctx context.Context, db execer, item *Machine) (bool, error) {
	next := sql.NullString{Valid: item.State != ""}
	if next.Valid {
		body, err := json.Marshal(item)
		if err != nil {
			return false, err
		}
		next.String = string(body)
	}
	result, err := db.ExecContext(ctx, "UPDATE clusters SET machine=? WHERE id=? AND machine IS ?", next, item.ClusterID, item.stored)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	if count == 1 {
		item.stored = next
	}
	return count == 1, err
}
