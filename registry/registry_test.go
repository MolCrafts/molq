package registry

import (
	"bytes"
	"database/sql"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/MolCrafts/molq/protocol"
	_ "modernc.org/sqlite"
)

func TestOpenPreservesIdentity(t *testing.T) {
	path := filepath.Join(t.TempDir(), "registry.db")
	first, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	id := first.ID
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if second.ID != id || id == "" {
		t.Fatalf("registry id = %q then %q", id, second.ID)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %o", info.Mode().Perm())
	}
}

func TestOpenRejectsForeignTables(t *testing.T) {
	path := filepath.Join(t.TempDir(), "registry.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("CREATE TABLE jobs(id TEXT)"); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()
	_, err = Open(path)
	item, ok := err.(*protocol.Error)
	if !ok || item.Kind != "STATE_SCHEMA_INCOMPATIBLE" {
		t.Fatalf("err = %#v", err)
	}
}

func TestOpenRejectsIncompleteRegistryWithoutRepair(t *testing.T) {
	for _, damage := range []string{
		"DELETE FROM settings WHERE key='id'",
		"UPDATE settings SET value='' WHERE key='id'",
		"DROP TABLE clusters",
	} {
		t.Run(damage, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "registry.db")
			reg, err := Open(path)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := reg.db.Exec(damage); err != nil {
				t.Fatal(err)
			}
			reg.Close()
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			opened, err := Open(path)
			if opened != nil {
				opened.Close()
			}
			failure, ok := err.(*protocol.Error)
			if !ok || failure.Kind != "STATE_SCHEMA_INCOMPATIBLE" {
				t.Fatalf("error = %#v", err)
			}
			after, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if string(before) != string(after) {
				t.Fatal("invalid registry was modified")
			}
		})
	}
}

func TestCorruptClusterDefinitionReturnsStructuredError(t *testing.T) {
	for _, definition := range []string{"null", "[]", "false", "invalid"} {
		t.Run(definition, func(t *testing.T) {
			reg, err := Open(filepath.Join(t.TempDir(), "registry.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer reg.Close()
			if _, err := reg.db.Exec("INSERT INTO clusters(id, name, definition, revision) VALUES ('broken','broken',?,1)", definition); err != nil {
				t.Fatal(err)
			}
			_, err = reg.Get("broken")
			failure, ok := err.(*protocol.Error)
			if !ok || failure.Kind != "STATE_SCHEMA_INCOMPATIBLE" {
				t.Fatalf("error = %#v", err)
			}
			var stored string
			if err := reg.db.QueryRow("SELECT definition FROM clusters WHERE id='broken'").Scan(&stored); err != nil {
				t.Fatal(err)
			}
			if stored != definition {
				t.Fatal("invalid definition was modified")
			}
		})
	}
}

func TestOnlyOneCallerOpensAMachine(t *testing.T) {
	reg := open(t, filepath.Join(t.TempDir(), "registry.db"))
	cluster, err := reg.Mutate(map[string]any{"name": "box", "lifecycle": map[string]any{}}, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	first, err := reg.Machine(t.Context(), cluster["id"].(string))
	if err != nil || first.State != "" || first.Definition == nil {
		t.Fatalf("machine = %+v, %v", first, err)
	}
	second := first
	first.State = "opening"
	if ok, err := reg.StoreMachine(t.Context(), &first); err != nil || !ok {
		t.Fatal(ok, err)
	}
	second.State = "opening"
	if ok, err := reg.StoreMachine(t.Context(), &second); err != nil || ok {
		t.Fatal("two callers opened one machine", ok, err)
	}
	revision := 1
	for _, definition := range []map[string]any{nil, {"name": "other", "lifecycle": map[string]any{}}} {
		_, err := reg.Mutate(definition, "box", &revision)
		if failure, ok := err.(*protocol.Error); !ok || failure.Kind != "CONFLICT" {
			t.Fatalf("a cluster with a machine was changed: %v", err)
		}
	}
	first.State = "open"
	first.Failure = map[string]any{"message": "the program is broken"}
	if ok, err := reg.StoreMachine(t.Context(), &first); err != nil || !ok {
		t.Fatal(ok, err)
	}
	mended := map[string]any{"name": "box", "lifecycle": map[string]any{"command": []any{"/fixed"}}}
	if _, err := reg.Mutate(map[string]any{"name": "other", "lifecycle": mended["lifecycle"]}, "box", &revision); err == nil {
		t.Fatal("more than the broken program was changed")
	}
	if _, err := reg.Mutate(mended, "box", &revision); err != nil {
		t.Fatalf("a broken program cannot be mended: %v", err)
	}
	revision++
	first.State = ""
	if ok, err := reg.StoreMachine(t.Context(), &first); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if _, err := reg.Mutate(nil, "box", &revision); err != nil {
		t.Fatal(err)
	}
}

func open(t *testing.T, path string) *Registry {
	t.Helper()
	reg, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reg.Close() })
	return reg
}

// The registry in use before this version becomes the five tables: Clusters and
// unfinished jobs stay, the receipts of old submissions go.
func TestTheRegistryInUseIsUpgraded(t *testing.T) {
	path := filepath.Join(t.TempDir(), "registry.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`
		CREATE TABLE schema_meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
		CREATE TABLE clusters(id TEXT PRIMARY KEY, name TEXT UNIQUE NOT NULL, definition TEXT NOT NULL, revision INTEGER NOT NULL);
		CREATE TABLE submission_operations(key_digest TEXT PRIMARY KEY NOT NULL, record TEXT NOT NULL, final INTEGER NOT NULL, legacy INTEGER NOT NULL);
		CREATE TABLE job_queue(seq INTEGER PRIMARY KEY, id TEXT UNIQUE NOT NULL, cluster_id TEXT NOT NULL, directory TEXT NOT NULL,
			state TEXT NOT NULL, gpus INTEGER NOT NULL, cpus INTEGER NOT NULL, changed_at INTEGER NOT NULL, record TEXT NOT NULL);
		INSERT INTO schema_meta VALUES ('schema_version','4'), ('registry_id','known');
		INSERT INTO clusters VALUES ('c1','box','{"name":"box"}',3);
		INSERT INTO submission_operations VALUES ('digest','{}',1,0);
		INSERT INTO job_queue VALUES (1,'molq-old','c1','/p',  'ended',  1,1,5,'{}'),
			(2,'molq-now','c1','/p/.molq/jobs/x','active',1,2,7,'{"lost":true}')`); err != nil {
		t.Fatal(err)
	}
	db.Close()
	for range 2 {
		reg := open(t, path)
		cluster, err := reg.Get("box")
		if err != nil || cluster["id"] != "c1" || cluster["revision"] != 3 || reg.ID != "known" {
			t.Fatalf("cluster = %v, %v, registry %q", cluster, err, reg.ID)
		}
		rows, err := reg.OpenJobs(t.Context())
		if err != nil || len(rows) != 1 || rows[0].ID != "molq-now" || rows[0].State != Active || rows[0].CPUs != 2 || string(rows[0].Record) != `{"lost":true}` {
			t.Fatalf("jobs = %+v, %v", rows, err)
		}
		tables, err := columns(t.Context(), reg.db)
		if err != nil || !sameTables(tables, currentTables) {
			t.Fatalf("tables = %v, %v", tables, err)
		}
		reg.Close()
	}
}

func TestOutputIsCompressedAndGivesItsSpaceBack(t *testing.T) {
	reg := open(t, filepath.Join(t.TempDir(), "registry.db"))
	pages := func() (count, free int) {
		for name, into := range map[string]*int{"page_count": &count, "freelist_count": &free} {
			if err := reg.db.QueryRow("PRAGMA " + name).Scan(into); err != nil {
				t.Fatal(err)
			}
		}
		return count, free
	}
	empty, _ := pages()
	noise := make([]byte, 400<<10) // Does not compress, so it needs pages.
	rand.New(rand.NewSource(1)).Read(noise)
	files := map[string][]byte{"stdout": bytes.Repeat([]byte("step 1 of 10: ok\n"), 40_000), "stderr": noise}
	if _, err := reg.AddJob(t.Context(), Job{ID: "molq-a", ClusterID: "c", Machine: "c", State: Active, Record: []byte("{}")}); err != nil {
		t.Fatal(err)
	}
	if err := reg.StoreOutput(t.Context(), "molq-a", files); err != nil {
		t.Fatal(err)
	}
	if full, _ := pages(); full-empty < 100 || full-empty > 130 {
		t.Fatalf("the output takes %d pages", full-empty)
	}
	if err := reg.DropJobs(t.Context(), "molq-a"); err != nil {
		t.Fatal(err)
	}
	if count, free := pages(); free != 0 || count > empty+2 {
		t.Fatalf("%d pages, %d free, %d when empty", count, free, empty)
	}
}

func TestOutputGoesWithItsJob(t *testing.T) {
	reg := open(t, filepath.Join(t.TempDir(), "registry.db"))
	job := Job{ID: "molq-a", ClusterID: "c", Machine: "c", State: Active, RequestKey: "k", Record: []byte("{}")}
	for _, want := range []bool{true, false} {
		if added, err := reg.AddJob(t.Context(), job); err != nil || added != want {
			t.Fatalf("added = %v, %v", added, err)
		}
		job.ID = "molq-b" // Another job with the same key.
	}
	text := []byte("a\x00\xff\ntail")
	if err := reg.StoreOutput(t.Context(), "molq-a", map[string][]byte{"stdout": text, "stderr": nil}); err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct {
		name          string
		offset, limit int
		want          []byte
	}{{"stdout", 0, 100, text}, {"stdout", 2, 3, text[2:5]}, {"stdout", 50, 10, nil}, {"stderr", 0, 10, nil}} {
		if data, err := reg.Output(t.Context(), "molq-a", item.name, item.offset, item.limit); err != nil || string(data) != string(item.want) {
			t.Fatalf("%+v: %q, %v", item, data, err)
		}
	}
	if err := reg.DropJobs(t.Context(), "molq-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.Output(t.Context(), "molq-a", "stdout", 0, 1); !os.IsNotExist(err) {
		t.Fatalf("output outlived its job: %v", err)
	}
	if added, err := reg.AddJob(t.Context(), job); err != nil || !added {
		t.Fatalf("the key was not released: %v, %v", added, err)
	}
}
