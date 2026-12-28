// Package registry is the one database of molq: settings, Clusters, machines,
// jobs and what the jobs wrote.
package registry

import (
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/MolCrafts/molq/protocol"
	"modernc.org/sqlite"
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

// connectionSettings belong to one connection. The driver replaces a connection
// whose call was cancelled, so they are part of the address of the database.
const connectionSettings = "?_pragma=busy_timeout(100)&_pragma=foreign_keys(1)&_pragma=synchronous(FULL)&_pragma=journal_size_limit(4194304)"

// openLimit is how long Open waits for another process that has the registry.
const openLimit = 5 * time.Second

// Open creates or upgrades the serve-owned registry.
func Open(path string) (*Registry, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, openError(err)
	}
	// SQLite gives its own files next to this one the same permissions, and they
	// hold the environments of waiting jobs. An existing file is not opened here:
	// closing it would drop the locks of another connection of this process.
	if file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600); err == nil {
		_ = file.Close()
	}
	db, err := sql.Open("sqlite", path+connectionSettings)
	if err != nil {
		return nil, openError(err)
	}
	db.SetMaxOpenConns(1)
	reg := &Registry{db: db, Path: path}
	// Another process may be creating or upgrading the same registry.
	err = reg.initialize()
	for limit := time.Now().Add(openLimit); err != nil && (Busy(err) || errors.Is(err, errCreated)) && time.Now().Before(limit); {
		time.Sleep(20 * time.Millisecond)
		err = reg.initialize()
	}
	if err != nil {
		_ = db.Close()
		return nil, openError(err)
	}
	return reg, nil
}

// Busy reports that another connection holds the registry, so that the same call
// may succeed in a moment.
func Busy(err error) bool {
	var failure *sqlite.Error
	return errors.As(err, &failure) && (failure.Code()&0xff == 5 || failure.Code()&0xff == 6) // SQLITE_BUSY, SQLITE_LOCKED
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
