package registry

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"github.com/MolCrafts/molq/protocol"
)

// Machine is a computer that the lifecycle of a Cluster opens. An empty State
// means that it is closed; only the others have a row. Only the queue changes
// it, so an open machine and the jobs that need it are decided together.
type Machine struct {
	ID         string         `json:"-"`
	ClusterID  string         `json:"-"`
	Definition map[string]any `json:"-"`
	// LastEnd is when the last job of the Cluster ended, or zero.
	LastEnd time.Time `json:"-"`

	State string `json:"state"` // opening, open or closing
	Since int64  `json:"since"`
	// Requested is when the lifecycle accepted the request to open it. It tells
	// one opening of the machine from the next.
	Requested int64 `json:"requested,omitempty"`
	// Tried is the time spent on reaching it since the lifecycle called it open.
	Tried Effort `json:"tried,omitzero"`
	// Reason is why the lifecycle says that it is gone.
	Reason string `json:"reason,omitempty"`
	// Checked is when the lifecycle last answered.
	Checked int64 `json:"checked,omitempty"`
	// BusyUntil keeps every other caller away while one talks to the lifecycle.
	BusyUntil int64          `json:"busy_until,omitempty"`
	Address   map[string]any `json:"address,omitempty"`
	Failure   map[string]any `json:"failure,omitempty"`
	// Capacity and Image belong to the machine of a single job. Another one is
	// as its Cluster describes it.
	Capacity map[string]any `json:"capacity,omitempty"`
	Image    string         `json:"image,omitempty"`

	stored sql.NullString // the text this value was read from
}

// Effort is how long somebody has really been trying something that fails. The
// time while no process was there to try, or this computer slept, says nothing.
type Effort struct {
	Seconds int64 `json:"seconds"`
	At      int64 `json:"at"` // when the last attempt ended
}

// The most that counts between two attempts.
const effortPause = 2 * time.Minute

// Add counts an attempt that began at start and ends now, and the pause before it.
func (e Effort) Add(start time.Time) Effort {
	spent := time.Since(start) // Stands still while the computer sleeps.
	if e.At > 0 {
		spent += min(max(0, time.Duration(start.Unix()-e.At)*time.Second), effortPause)
	}
	return Effort{Seconds: e.Seconds + int64(spent.Round(time.Second)/time.Second), At: time.Now().Unix()}
}

// Over reports that the time spent is longer than the limit.
func (e Effort) Over(limit time.Duration) bool { return time.Duration(e.Seconds)*time.Second > limit }

func machineRows(ctx context.Context, db queryer, where string, args ...any) ([]Machine, error) {
	rows, err := db.QueryContext(ctx, `SELECT k.id, c.id, c.definition, m.record,
		(SELECT COALESCE(MAX(changed_at), 0) FROM jobs WHERE machine=k.id AND state='ended')
		FROM (SELECT id, id AS cluster_id FROM clusters UNION SELECT id, cluster_id FROM machines
			UNION SELECT machine, cluster_id FROM jobs WHERE state<>'ended') k
		JOIN clusters c ON c.id=k.cluster_id LEFT JOIN machines m ON m.id=k.id WHERE `+where, args...)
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
		if err := rows.Scan(&item.ID, &item.ClusterID, &definition, &stored, &ended); err != nil {
			return nil, err
		}
		if err := protocol.Unmarshal([]byte(definition), &item.Definition); err != nil || item.Definition["lifecycle"] == nil {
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

// Machines returns the machine of every Cluster that has a lifecycle, and of
// every open job that has one of its own.
func (r *Registry) Machines(ctx context.Context) ([]Machine, error) {
	return machineRows(ctx, r.db, "1")
}

// Machine returns one machine. One that does not exist is closed.
func (r *Registry) Machine(ctx context.Context, id string) (Machine, error) {
	items, err := machineRows(ctx, r.db, "k.id=?", id)
	if err != nil || len(items) == 0 {
		return Machine{ID: id}, err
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
	var result sql.Result
	var err error
	switch {
	case !item.stored.Valid && !next.Valid:
		return true, nil
	case !item.stored.Valid:
		result, err = db.ExecContext(ctx, "INSERT INTO machines SELECT ?, id, ? FROM clusters WHERE id=? ON CONFLICT(id) DO NOTHING", item.ID, next, item.ClusterID)
	case !next.Valid:
		result, err = db.ExecContext(ctx, "DELETE FROM machines WHERE id=? AND record=?", item.ID, item.stored)
	default:
		result, err = db.ExecContext(ctx, "UPDATE machines SET record=? WHERE id=? AND record=?", next, item.ID, item.stored)
	}
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	if count == 1 {
		item.stored = next
	}
	return count == 1, err
}
