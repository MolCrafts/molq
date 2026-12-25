package registry

import (
	"context"
	"database/sql"
	"os"
	"time"
)

const queueTable = `CREATE TABLE IF NOT EXISTS job_queue (
	seq INTEGER PRIMARY KEY,
	id TEXT UNIQUE NOT NULL,
	cluster_id TEXT NOT NULL,
	directory TEXT NOT NULL,
	state TEXT NOT NULL CHECK(state IN ('waiting','starting','active','ended')),
	gpus INTEGER NOT NULL,
	cpus INTEGER NOT NULL,
	changed_at INTEGER NOT NULL,
	record TEXT NOT NULL
)`

// The states of a queue entry. An entry holds its GPUs and CPUs while it is
// starting or active.
const (
	QueueWaiting  = "waiting"
	QueueStarting = "starting"
	QueueActive   = "active"
	QueueEnded    = "ended"
)

// QueueEntry is one submission counted against the budgets of this machine.
type QueueEntry struct {
	Seq       int64
	ID        string
	ClusterID string
	Directory string
	State     string
	GPUs      int
	CPUs      int
	ChangedAt time.Time
	Record    []byte
}

const queueColumns = "seq, id, cluster_id, directory, state, gpus, cpus, changed_at, record"

type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func queueRows(ctx context.Context, db queryer, where string, args ...any) ([]QueueEntry, error) {
	rows, err := db.QueryContext(ctx, "SELECT "+queueColumns+" FROM job_queue WHERE "+where+" ORDER BY seq", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []QueueEntry
	for rows.Next() {
		var item QueueEntry
		var changed int64
		if err := rows.Scan(&item.Seq, &item.ID, &item.ClusterID, &item.Directory, &item.State, &item.GPUs, &item.CPUs, &changed, &item.Record); err != nil {
			return nil, err
		}
		item.ChangedAt = time.Unix(changed, 0).UTC()
		out = append(out, item)
	}
	return out, rows.Err()
}

// Enqueue appends one waiting submission.
func (r *Registry) Enqueue(ctx context.Context, item QueueEntry) error {
	_, err := r.db.ExecContext(ctx, `INSERT INTO job_queue(id, cluster_id, directory, state, gpus, cpus, changed_at, record)
		VALUES (?, ?, ?, 'waiting', ?, ?, ?, ?)`,
		item.ID, item.ClusterID, item.Directory, item.GPUs, item.CPUs, time.Now().Unix(), string(item.Record))
	return err
}

// Queued returns one entry, or os.ErrNotExist.
func (r *Registry) Queued(ctx context.Context, id string) (QueueEntry, error) {
	rows, err := queueRows(ctx, r.db, "id=?", id)
	if err != nil {
		return QueueEntry{}, err
	}
	if len(rows) == 0 {
		return QueueEntry{}, os.ErrNotExist
	}
	return rows[0], nil
}

// OpenQueue returns every entry that waits or holds a place, oldest first.
func (r *Registry) OpenQueue(ctx context.Context) ([]QueueEntry, error) {
	return queueRows(ctx, r.db, "state<>'ended'")
}

// ClusterQueue returns every entry of one Cluster, oldest first.
func (r *Registry) ClusterQueue(ctx context.Context, cluster string) ([]QueueEntry, error) {
	return queueRows(ctx, r.db, "cluster_id=?", cluster)
}

// ClaimQueued marks the waiting entry that choose names as starting. choose
// sees every open entry and no other process can change them meanwhile, so two
// serve processes never hand out the same place.
func (r *Registry) ClaimQueued(ctx context.Context, choose func([]QueueEntry) string) (QueueEntry, bool, error) {
	conn, err := r.db.Conn(ctx)
	if err != nil {
		return QueueEntry{}, false, err
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return QueueEntry{}, false, err
	}
	done := false
	defer func() {
		if !done {
			_, _ = conn.ExecContext(context.WithoutCancel(ctx), "ROLLBACK")
		}
	}()
	rows, err := queueRows(ctx, conn, "state<>'ended'")
	if err != nil {
		return QueueEntry{}, false, err
	}
	id := choose(rows)
	for _, item := range rows {
		if item.ID != id || item.State != QueueWaiting {
			continue
		}
		now := time.Now().UTC()
		if _, err := conn.ExecContext(ctx, "UPDATE job_queue SET state='starting', changed_at=? WHERE id=?", now.Unix(), id); err != nil {
			return QueueEntry{}, false, err
		}
		if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
			return QueueEntry{}, false, err
		}
		done = true
		item.State, item.ChangedAt = QueueStarting, now
		return item, true, nil
	}
	return QueueEntry{}, false, nil
}

// MoveQueued changes an entry's state and record if it is still in state from.
func (r *Registry) MoveQueued(ctx context.Context, id, from, to string, record []byte) (bool, error) {
	result, err := r.db.ExecContext(ctx, "UPDATE job_queue SET state=?, changed_at=?, record=? WHERE id=? AND state=?",
		to, time.Now().Unix(), string(record), id, from)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == 1, err
}

// DropQueued deletes an entry that never reached a Scheduler.
func (r *Registry) DropQueued(ctx context.Context, id string) error {
	_, err := r.db.ExecContext(ctx, "DELETE FROM job_queue WHERE id=?", id)
	return err
}

// PruneQueue deletes entries that ended before the given time.
func (r *Registry) PruneQueue(ctx context.Context, before time.Time) error {
	_, err := r.db.ExecContext(ctx, "DELETE FROM job_queue WHERE state='ended' AND changed_at<?", before.Unix())
	return err
}

// upgradeQueue adds the queue to a registry of schema 3.
func (r *Registry) upgradeQueue() error {
	tx, err := r.db.Begin()
	if err != nil {
		return migrationFailure(err)
	}
	defer tx.Rollback()
	for _, statement := range []string{queueTable, "UPDATE schema_meta SET value='" + schemaVersion + "' WHERE key='schema_version'"} {
		if _, err := tx.Exec(statement); err != nil {
			return migrationFailure(err)
		}
	}
	return tx.Commit()
}
