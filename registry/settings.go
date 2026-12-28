package registry

import (
	"encoding/json"

	"github.com/MolCrafts/molq/protocol"
)

// Setting is one value the user stored: a runtime setting, a preset or the
// defaults of a project.
type Setting struct {
	Key   string
	Value any
}

func settingError(err error) error {
	return protocol.Fail("STATE_BUSY", "Cannot read or write settings", map[string]any{"detail": err.Error()})
}

// Settings returns every value of one kind in key order.
func (r *Registry) Settings(kind string) ([]Setting, error) {
	rows, err := r.db.Query("SELECT key, value FROM settings WHERE kind=? ORDER BY key", kind)
	if err != nil {
		return nil, settingError(err)
	}
	defer rows.Close()
	out := []Setting{}
	for rows.Next() {
		var item Setting
		var body []byte
		if err := rows.Scan(&item.Key, &body); err != nil {
			return nil, settingError(err)
		}
		if err := json.Unmarshal(body, &item.Value); err != nil {
			return nil, settingError(err)
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, settingError(err)
	}
	return out, nil
}

// SetSetting stores one value.
func (r *Registry) SetSetting(kind, key string, value any) error {
	body, err := json.Marshal(value)
	if err != nil {
		return protocol.Fail("INVALID_INPUT", "The value is not JSON", nil)
	}
	if _, err := r.db.Exec("INSERT INTO settings VALUES (?, ?, ?) ON CONFLICT(kind, key) DO UPDATE SET value=excluded.value", kind, key, string(body)); err != nil {
		return settingError(err)
	}
	return nil
}

// RemoveSetting deletes one value and reports whether it existed.
func (r *Registry) RemoveSetting(kind, key string) (bool, error) {
	result, err := r.db.Exec("DELETE FROM settings WHERE kind=? AND key=?", kind, key)
	if err != nil {
		return false, settingError(err)
	}
	count, err := result.RowsAffected()
	return count == 1, err
}
