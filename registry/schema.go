package registry

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"

	"github.com/MolCrafts/molq/protocol"
)

const schemaVersion = "6"

// Everything molq keeps on this computer is in these five tables.
var schema = []string{
	// What the user set, plus the identity of this registry (kind "registry").
	`CREATE TABLE settings (
		kind TEXT NOT NULL,
		key TEXT NOT NULL,
		value TEXT NOT NULL,
		PRIMARY KEY (kind, key)
	)`,
	`CREATE TABLE clusters (
		id TEXT PRIMARY KEY,
		name TEXT UNIQUE NOT NULL,
		definition TEXT NOT NULL,
		revision INTEGER NOT NULL
	)`,
	// The computers molq opened for Clusters with a lifecycle and has not closed.
	`CREATE TABLE machines (
		id TEXT PRIMARY KEY,
		cluster_id TEXT NOT NULL,
		record TEXT NOT NULL
	)`,
	// One row per submission, written before its Scheduler hears of it.
	`CREATE TABLE jobs (
		seq INTEGER PRIMARY KEY,
		id TEXT UNIQUE NOT NULL,
		cluster_id TEXT NOT NULL,
		machine TEXT NOT NULL,
		directory TEXT NOT NULL,
		state TEXT NOT NULL CHECK(state IN ('waiting','starting','active','finished','ended')),
		gpus INTEGER NOT NULL,
		cpus INTEGER NOT NULL,
		changed_at INTEGER NOT NULL,
		request_key TEXT UNIQUE,
		record TEXT NOT NULL
	)`,
	`CREATE INDEX open_jobs ON jobs(seq) WHERE state<>'ended'`,
	`CREATE INDEX cluster_jobs ON jobs(cluster_id, changed_at)`,
	`CREATE INDEX machine_jobs ON jobs(machine, changed_at)`,
	// What an ended job wrote, one row per file.
	`CREATE TABLE job_output (
		job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
		name TEXT NOT NULL,
		data BLOB NOT NULL,
		PRIMARY KEY (job_id, name)
	)`,
}

func incompatible() error {
	return protocol.Fail("STATE_SCHEMA_INCOMPATIBLE", "Registry file is not a molq registry of this version", nil)
}

// errCreated says that another process made the tables first.
var errCreated = errors.New("another process created the registry")

// columns returns the tables of a database and what each one is made of.
func columns(ctx context.Context, db queryer) (map[string]string, error) {
	rows, err := db.QueryContext(ctx, `SELECT t.name, group_concat(c.name, ' ') FROM sqlite_master t, pragma_table_info(t.name) c
		WHERE t.type='table' GROUP BY t.name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var name, list string
		if err := rows.Scan(&name, &list); err != nil {
			return nil, err
		}
		out[name] = list
	}
	return out, rows.Err()
}

// currentTables is what columns reports for a registry of this version.
var currentTables = map[string]string{
	"settings":   "kind key value",
	"clusters":   "id name definition revision",
	"machines":   "id cluster_id record",
	"jobs":       "seq id cluster_id machine directory state gpus cpus changed_at request_key record",
	"job_output": "job_id name data",
}

func sameTables(got, want map[string]string) bool {
	if len(got) != len(want) {
		return false
	}
	for name, list := range want {
		if got[name] != list {
			return false
		}
	}
	return true
}

func (r *Registry) initialize() error {
	tables, err := columns(context.Background(), r.db)
	if Busy(err) {
		return err
	}
	if err != nil {
		return incompatible()
	}
	version := ""
	switch {
	case len(tables) == 0:
	case sameTables(tables, currentTables):
		if err := r.db.QueryRow("SELECT value FROM settings WHERE kind='registry' AND key='schema_version'").Scan(&version); err != nil || version != schemaVersion {
			return unreadable(err)
		}
	case sameTables(tables, tables4):
		if err := r.db.QueryRow("SELECT value FROM schema_meta WHERE key='schema_version'").Scan(&version); err != nil || version != "4" {
			return unreadable(err)
		}
	default:
		return incompatible()
	}
	if version != "" {
		query := "SELECT value FROM settings WHERE kind='registry' AND key='id'"
		if version == "4" {
			query = "SELECT value FROM schema_meta WHERE key='registry_id'"
		}
		if err := r.db.QueryRow(query).Scan(&r.ID); err != nil || r.ID == "" {
			return unreadable(err)
		}
	}
	if runtime.GOOS != "windows" { // Before the first write, which makes the other files.
		if err := os.Chmod(r.Path, 0o600); err != nil {
			return err
		}
	}
	for _, setting := range []string{
		"auto_vacuum=INCREMENTAL", // Takes effect in a new file, or with the VACUUM of an upgrade.
		"journal_mode=WAL",
	} {
		if _, err := r.db.Exec("PRAGMA " + setting); err != nil {
			return fmt.Errorf("set %s: %w", setting, err)
		}
	}
	if version == schemaVersion {
		return nil
	}
	return r.create(tables, version == "4")
}

// unreadable keeps the answer that somebody else has the file.
func unreadable(err error) error {
	if Busy(err) {
		return err
	}
	return incompatible()
}

// create makes the tables of a new registry, or of an older one it replaces,
// unless the tables found before are no longer the ones that are there.
func (r *Registry) create(found map[string]string, upgrade bool) error {
	id := r.ID
	if id == "" {
		var err error
		if id, err = newUUID(); err != nil {
			return err
		}
	}
	ctx := context.Background()
	conn, err := r.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return err
	}
	defer func() { _, _ = conn.ExecContext(ctx, "ROLLBACK") }() // Nothing after a COMMIT.
	if now, err := columns(ctx, conn); err != nil {
		return err
	} else if !sameTables(now, found) {
		return errCreated
	}
	statements := schema
	if upgrade {
		statements = append(append(append([]string{}, before4...), schema...), after4...)
	}
	for _, statement := range statements {
		if _, err := conn.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	for key, value := range map[string]string{"schema_version": schemaVersion, "id": id} {
		if _, err := conn.ExecContext(ctx, "INSERT INTO settings VALUES ('registry', ?, ?)", key, value); err != nil {
			return err
		}
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		return err
	}
	r.ID = id
	if upgrade {
		_, _ = conn.ExecContext(ctx, "VACUUM") // Give the space of the old receipts back.
	}
	return nil
}

// The registry of molq 1.0 before this version. It keeps its Clusters and its
// unfinished jobs; receipts of accepted submissions served no other purpose
// than to repeat an answer, and are gone with their table.
var tables4 = map[string]string{
	"schema_meta":           "key value",
	"clusters":              "id name definition revision",
	"submission_operations": "key_digest record final legacy",
	"job_queue":             "seq id cluster_id directory state gpus cpus changed_at record",
}

var before4 = []string{"ALTER TABLE clusters RENAME TO clusters4"}

var after4 = []string{
	"INSERT INTO clusters SELECT id, name, definition, revision FROM clusters4",
	`INSERT INTO jobs(id, cluster_id, machine, directory, state, gpus, cpus, changed_at, record)
		SELECT id, cluster_id, cluster_id, directory, state, gpus, cpus, changed_at, record FROM job_queue WHERE state<>'ended' ORDER BY seq`,
	"DROP TABLE clusters4", "DROP TABLE job_queue", "DROP TABLE submission_operations", "DROP TABLE schema_meta",
}
