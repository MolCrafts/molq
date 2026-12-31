package registry

import (
	"database/sql"
	"encoding/json"
	"errors"
	"maps"

	"github.com/MolCrafts/molq/protocol"
	"modernc.org/sqlite"
)

// List returns destination definitions without live job state.
func (r *Registry) List() ([]map[string]any, error) {
	rows, err := r.db.Query("SELECT id, definition, revision FROM clusters ORDER BY name")
	if err != nil {
		return nil, protocol.Fail("STATE_BUSY", "Registry busy; retry this configuration operation", nil)
	}
	defer rows.Close()
	var result []map[string]any
	for rows.Next() {
		item, err := scanCluster(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, item)
	}
	if result == nil {
		result = []map[string]any{}
	}
	return result, rows.Err()
}

// Get resolves one registered name or stable ID.
func (r *Registry) Get(key string) (map[string]any, error) {
	row := r.db.QueryRow("SELECT id, definition, revision FROM clusters WHERE id=? OR name=?", key, key)
	var id, definition string
	var revision int
	if err := row.Scan(&id, &definition, &revision); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, protocol.Fail("CLUSTER_NOT_FOUND", "Unknown Cluster", map[string]any{"cluster": key})
		}
		return nil, protocol.Fail("STATE_BUSY", "Registry busy; retry this configuration operation", nil)
	}
	return decodeCluster(id, definition, revision)
}

// Mutate registers, updates, or removes one destination under a revision check.
func (r *Registry) Mutate(definition map[string]any, key string, expectedRevision *int) (map[string]any, error) {
	tx, err := r.db.Begin()
	if err != nil {
		return nil, protocol.Fail("STATE_BUSY", "Registry busy; retry this configuration operation", nil)
	}
	rollback := true
	defer func() {
		if rollback {
			_ = tx.Rollback()
		}
	}()
	var identity string
	if key == "" {
		identity, err = newUUID()
		if err != nil {
			return nil, err
		}
		encoded, err := json.Marshal(definition)
		if err != nil {
			return nil, protocol.Fail("INVALID_INPUT", "Cluster definition is not JSON", nil)
		}
		if _, err := tx.Exec("INSERT INTO clusters(id, name, definition, revision) VALUES (?,?,?,1)", identity, definition["name"], string(encoded)); err != nil {
			return nil, registryWriteError(err)
		}
	} else {
		old, err := getTx(tx, key)
		if err != nil {
			return nil, err
		}
		identity, _ = old["id"].(string)
		revision, _ := protocol.Int(old["revision"])
		if expectedRevision == nil || revision != *expectedRevision {
			return nil, protocol.Fail("CONFLICT", "Cluster revision changed", map[string]any{"current_revision": revision})
		}
		query := "SELECT COUNT(*) FROM machines WHERE cluster_id=?"
		if mendsLifecycle(old, definition) {
			// A lifecycle that fails cannot close its machine until it is mended.
			query += " AND json_extract(record, '$.failure') IS NULL"
		}
		machines := 0
		if err := tx.QueryRow(query, identity).Scan(&machines); err != nil {
			return nil, protocol.Fail("STATE_BUSY", "Registry busy; retry this configuration operation", nil)
		}
		if machines > 0 {
			// Without its definition nobody could close the machine again.
			return nil, protocol.Fail("CONFLICT", "The machine of this Cluster is not closed; close it first", map[string]any{"cluster": key})
		}
		if definition == nil {
			if _, err := tx.Exec("DELETE FROM clusters WHERE id=?", identity); err != nil {
				return nil, registryWriteError(err)
			}
		} else {
			for _, field := range []string{"scheduler", "transport"} {
				if !jsonEqual(destination(old[field]), destination(definition[field])) {
					return nil, protocol.Fail("INVALID_INPUT", "Changed compute destination requires a new Cluster ID", map[string]any{"field": field})
				}
			}
			encoded, err := json.Marshal(definition)
			if err != nil {
				return nil, protocol.Fail("INVALID_INPUT", "Cluster definition is not JSON", nil)
			}
			if _, err := tx.Exec("UPDATE clusters SET name=?, definition=?, revision=revision+1 WHERE id=?", definition["name"], string(encoded), identity); err != nil {
				return nil, registryWriteError(err)
			}
		}
	}
	var result map[string]any
	if definition != nil {
		result, err = getTx(tx, identity)
		if err != nil {
			return nil, err
		}
	} else {
		result = map[string]any{"removed": identity}
	}
	if err := tx.Commit(); err != nil {
		return nil, protocol.Fail("STATE_BUSY", "Registry busy; retry this configuration operation", nil)
	}
	rollback = false
	return result, nil
}

// mendsLifecycle reports a change of the lifecycle and of nothing else.
func mendsLifecycle(old, definition map[string]any) bool {
	if old["lifecycle"] == nil || definition["lifecycle"] == nil {
		return false
	}
	rest := maps.Clone(old)
	for _, field := range []string{"id", "revision"} {
		delete(rest, field)
	}
	rest["lifecycle"] = definition["lifecycle"]
	return jsonEqual(rest, definition)
}

func getTx(tx *sql.Tx, key string) (map[string]any, error) {
	var id, definition string
	var revision int
	err := tx.QueryRow("SELECT id, definition, revision FROM clusters WHERE id=? OR name=?", key, key).Scan(&id, &definition, &revision)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, protocol.Fail("CLUSTER_NOT_FOUND", "Unknown Cluster", map[string]any{"cluster": key})
	}
	if err != nil {
		return nil, protocol.Fail("STATE_BUSY", "Registry busy; retry this configuration operation", nil)
	}
	return decodeCluster(id, definition, revision)
}

func scanCluster(rows *sql.Rows) (map[string]any, error) {
	var id, definition string
	var revision int
	if err := rows.Scan(&id, &definition, &revision); err != nil {
		return nil, err
	}
	return decodeCluster(id, definition, revision)
}

func decodeCluster(id, definition string, revision int) (map[string]any, error) {
	var body map[string]any
	if err := protocol.Unmarshal([]byte(definition), &body); err != nil || body == nil {
		return nil, protocol.Fail("STATE_SCHEMA_INCOMPATIBLE", "Cluster definition is not an object", nil)
	}
	body["id"] = id
	body["revision"] = revision
	return body, nil
}

func registryWriteError(err error) error {
	var sqliteErr *sqlite.Error
	if errors.As(err, &sqliteErr) && sqliteErr.Code()&0xff == 19 { // SQLITE_CONSTRAINT and its extended codes
		return protocol.Fail("CONFLICT", "Cluster name already registered", nil)
	}
	return protocol.Fail("STATE_BUSY", "Registry busy; retry this configuration operation", nil)
}

func jsonEqual(left, right any) bool {
	a, _ := json.Marshal(left)
	b, _ := json.Marshal(right)
	return string(a) == string(b)
}

// destination is the part of a binding that says where jobs go. A program may
// move to another path, and still reach the same place.
func destination(binding any) any {
	if fields, ok := binding.(map[string]any); ok && fields["command"] != nil {
		return map[string]any{"config": fields["config"]}
	}
	return binding
}
