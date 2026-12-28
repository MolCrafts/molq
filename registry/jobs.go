package registry

import (
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"errors"
	"io"
	"os"
	"time"
)

// The states of a job. It holds its GPUs and CPUs while it is starting or
// active. A finished job is over, but its files are still where it ran; an ended
// one needs nothing but this database.
const (
	Waiting  = "waiting"
	Starting = "starting"
	Active   = "active"
	Finished = "finished"
	Ended    = "ended"
)

// Job is one submission: one job, or an array and its members.
type Job struct {
	Seq       int64
	ID        string
	ClusterID string
	// Machine is where the job runs: its Cluster, or, under the job's own ID, a
	// machine that is opened for this job alone.
	Machine   string
	Directory string
	State     string
	GPUs      int
	CPUs      int
	ChangedAt time.Time
	// RequestKey is a digest of the key a client repeats its submission with.
	RequestKey string
	Record     []byte
}

// Alone reports that a machine is opened for this job only.
func (j Job) Alone() bool { return j.Machine != j.ClusterID }

// Over reports that the job no longer runs.
func (j Job) Over() bool { return j.State == Finished || j.State == Ended }

const jobColumns = "seq, id, cluster_id, machine, directory, state, gpus, cpus, changed_at, COALESCE(request_key, ''), record"

type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func jobRows(ctx context.Context, db queryer, where string, args ...any) ([]Job, error) {
	rows, err := db.QueryContext(ctx, "SELECT "+jobColumns+" FROM jobs WHERE "+where+" ORDER BY seq", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Job
	for rows.Next() {
		var item Job
		var changed int64
		if err := rows.Scan(&item.Seq, &item.ID, &item.ClusterID, &item.Machine, &item.Directory, &item.State, &item.GPUs, &item.CPUs, &changed, &item.RequestKey, &item.Record); err != nil {
			return nil, err
		}
		item.ChangedAt = time.Unix(changed, 0).UTC()
		out = append(out, item)
	}
	return out, rows.Err()
}

// AddJob stores a submission, unless its request key is taken.
func (r *Registry) AddJob(ctx context.Context, item Job) (bool, error) {
	key := sql.NullString{String: item.RequestKey, Valid: item.RequestKey != ""}
	result, err := r.db.ExecContext(ctx, `INSERT INTO jobs(id, cluster_id, machine, directory, state, gpus, cpus, changed_at, request_key, record)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(request_key) DO NOTHING`,
		item.ID, item.ClusterID, item.Machine, item.Directory, item.State, item.GPUs, item.CPUs, time.Now().Unix(), key, string(item.Record))
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == 1, err
}

func (r *Registry) oneJob(ctx context.Context, where, value string) (Job, error) {
	rows, err := jobRows(ctx, r.db, where, value)
	if err != nil {
		return Job{}, err
	}
	if len(rows) == 0 {
		return Job{}, os.ErrNotExist
	}
	return rows[0], nil
}

// Job returns one job, or os.ErrNotExist.
func (r *Registry) Job(ctx context.Context, id string) (Job, error) {
	return r.oneJob(ctx, "id=?", id)
}

// Requested returns the job submitted with a request key, or os.ErrNotExist.
func (r *Registry) Requested(ctx context.Context, digest string) (Job, error) {
	return r.oneJob(ctx, "request_key=?", digest)
}

// OpenJobs returns every job molq still has something to do for, oldest first.
func (r *Registry) OpenJobs(ctx context.Context) ([]Job, error) {
	return jobRows(ctx, r.db, "state<>'ended'")
}

// ClusterJobs returns the jobs of one Cluster that did not end before since.
func (r *Registry) ClusterJobs(ctx context.Context, cluster string, since time.Time) ([]Job, error) {
	return jobRows(ctx, r.db, "cluster_id=? AND (state<>'ended' OR changed_at>=?)", cluster, since.Unix())
}

// EndedJobs returns the next jobs that ended before the given time. after is the
// Seq of the last one seen, so that jobs which have to stay hide no other.
func (r *Registry) EndedJobs(ctx context.Context, before time.Time, after int64) ([]Job, error) {
	return jobRows(ctx, r.db, "seq IN (SELECT seq FROM jobs WHERE state='ended' AND changed_at<? AND seq>? ORDER BY seq LIMIT 1000)", before.Unix(), after)
}

// Turn is what the queue does next: start one waiting entry, or change one
// machine. The zero value does nothing.
type Turn struct {
	Start   string
	Machine *Machine
}

// TakeTurn lets choose decide on every open entry and machine, and carries the
// decision out before anything else can change them. So two serve processes never
// hand out the same place, and no entry starts on a machine that is closing. It
// returns the entry that is starting now, and whether anything was done.
func (r *Registry) TakeTurn(ctx context.Context, choose func([]Job, []Machine) Turn) (Job, bool, error) {
	conn, err := r.db.Conn(ctx)
	if err != nil {
		return Job{}, false, err
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return Job{}, false, err
	}
	done := false
	defer func() {
		if !done {
			_, _ = conn.ExecContext(context.WithoutCancel(ctx), "ROLLBACK")
		}
	}()
	rows, err := jobRows(ctx, conn, "state<>'ended'")
	if err != nil {
		return Job{}, false, err
	}
	machines, err := machineRows(ctx, conn, "1")
	if err != nil {
		return Job{}, false, err
	}
	turn := choose(rows, machines)
	var started Job
	if turn.Machine != nil {
		if stored, err := storeMachine(ctx, conn, turn.Machine); err != nil || !stored {
			return Job{}, false, err
		}
	} else {
		for _, item := range rows {
			if item.ID == turn.Start && item.State == Waiting {
				started = item
			}
		}
		if started.ID == "" {
			return Job{}, false, nil
		}
		started.State, started.ChangedAt = Starting, time.Now().UTC()
		if _, err := conn.ExecContext(ctx, "UPDATE jobs SET state='starting', changed_at=? WHERE id=?", started.ChangedAt.Unix(), started.ID); err != nil {
			return Job{}, false, err
		}
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		return Job{}, false, err
	}
	done = true
	return started, true, nil
}

// MoveJob changes a job's state and record if it is still in state from.
func (r *Registry) MoveJob(ctx context.Context, id, from, to string, record []byte) (bool, error) {
	result, err := r.db.ExecContext(ctx, "UPDATE jobs SET state=?, changed_at=?, record=? WHERE id=? AND state=?",
		to, time.Now().Unix(), string(record), id, from)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == 1, err
}

// DropJobs deletes jobs together with their output.
func (r *Registry) DropJobs(ctx context.Context, ids ...string) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, id := range ids {
		if _, err := tx.ExecContext(ctx, "DELETE FROM jobs WHERE id=?", id); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	// Give the space back; one Query, because each step of it frees one page.
	rows, err := r.db.QueryContext(ctx, "PRAGMA incremental_vacuum")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
	}
	return rows.Err()
}

// StoreOutput keeps what a job wrote, by file name, compressed.
func (r *Registry) StoreOutput(ctx context.Context, id string, files map[string][]byte) error {
	packs := map[string][]byte{} // Made before anybody has to wait for this transaction.
	for name, data := range files {
		var packed bytes.Buffer
		writer := gzip.NewWriter(&packed)
		if _, err := writer.Write(data); err != nil {
			return err
		}
		if err := writer.Close(); err != nil {
			return err
		}
		packs[name] = packed.Bytes()
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for name, packed := range packs {
		if _, err := tx.ExecContext(ctx, "INSERT INTO job_output VALUES (?, ?, ?) ON CONFLICT(job_id, name) DO UPDATE SET data=excluded.data", id, name, packed); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// HasOutput reports whether some output of a job is stored.
func (r *Registry) HasOutput(ctx context.Context, id string) (bool, error) {
	var count int
	err := r.db.QueryRowContext(ctx, "SELECT count(*) FROM job_output WHERE job_id=?", id).Scan(&count)
	return count > 0, err
}

// Output returns a part of one stored file, or os.ErrNotExist.
func (r *Registry) Output(ctx context.Context, id, name string, offset, limit int) ([]byte, error) {
	var packed []byte
	err := r.db.QueryRowContext(ctx, "SELECT data FROM job_output WHERE job_id=? AND name=?", id, name).Scan(&packed)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, os.ErrNotExist
	}
	if err != nil {
		return nil, err
	}
	reader, err := gzip.NewReader(bytes.NewReader(packed))
	if err != nil {
		return nil, err
	}
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, err
	}
	start := min(offset, len(data))
	return data[start:min(start+limit, len(data))], nil
}
