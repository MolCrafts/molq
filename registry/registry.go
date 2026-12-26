// Package registry is the one database of molq: settings, Clusters, machines,
// jobs and what the jobs wrote.
package registry

import (
	"crypto/rand"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"runtime"

	"github.com/MolCrafts/molq/protocol"
	_ "modernc.org/sqlite"
)

// Registry is the database of one serve process.
type Registry struct {
	db   *sql.DB
	ID   string
	Path string
}

// DefaultPath is the registry used when the config file does not select one.
// It lives next to the configuration file.
func DefaultPath() string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		home = "."
	}
	return filepath.Join(home, ".molcrafts", "molq", "registry.db")
}

// Open creates or upgrades the serve-owned registry.
func Open(path string) (*Registry, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, openError(err)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, openError(err)
	}
	db.SetMaxOpenConns(1)
	reg := &Registry{db: db, Path: path}
	if err := reg.initialize(); err != nil {
		_ = db.Close()
		return nil, openError(err)
	}
	if runtime.GOOS != "windows" {
		if err := os.Chmod(path, 0o600); err != nil {
			_ = db.Close()
			return nil, err
		}
	}
	return reg, nil
}

func openError(err error) error {
	if _, ok := err.(*protocol.Error); ok {
		return err
	}
	return protocol.Fail("STATE_BUSY", "Cannot open the registry", map[string]any{"detail": err.Error()})
}

// Close releases the registry connection.
func (r *Registry) Close() error { return r.db.Close() }

func random() ([16]byte, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return value, err
	}
	value[6] = (value[6] & 0x0f) | 0x40
	value[8] = (value[8] & 0x3f) | 0x80
	return value, nil
}

func newUUID() (string, error) {
	value, err := random()
	return fmt.Sprintf("%x-%x-%x-%x-%x", value[0:4], value[4:6], value[6:8], value[8:10], value[10:]), err
}

// NewHex is a UUID without hyphens, matching the serve process identity.
func NewHex() (string, error) {
	value, err := random()
	return fmt.Sprintf("%x", value[:]), err
}
