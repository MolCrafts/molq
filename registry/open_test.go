package registry

import (
	"compress/gzip"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestTwoFirstStartsMakeOneRegistry(t *testing.T) {
	for range 10 {
		path := filepath.Join(t.TempDir(), "registry.db")
		ids := make([]string, 4)
		var group sync.WaitGroup
		for index := range ids {
			group.Go(func() {
				item, err := Open(path)
				if err != nil {
					t.Error(err, err.Error())
					return
				}
				defer item.Close()
				ids[index] = item.ID
			})
		}
		group.Wait()
		for _, id := range ids {
			if id == "" || id != ids[0] {
				t.Fatalf("identities = %q", ids)
			}
		}
	}
}

func TestOthersCannotReadTheRegistry(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no permission bits")
	}
	path := filepath.Join(t.TempDir(), "registry.db")
	item := open(t, path)
	if _, err := item.AddJob(t.Context(), Job{ID: "a", ClusterID: "c", Machine: "c", State: Waiting, Record: []byte(`{"env":"secret"}`)}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{path, path + "-wal", path + "-shm"} {
		info, err := os.Stat(name)
		if err != nil || info.Mode().Perm() != 0o600 {
			t.Errorf("%s: %v, %v", filepath.Base(name), info, err)
		}
	}
}

// Compressing a lot of output must not keep everybody else out. Writing the result
// may, for a moment: on a busy disk that takes longer than a connection waits.
func TestStoringOutputHoldsNobodyUp(t *testing.T) {
	path := filepath.Join(t.TempDir(), "registry.db")
	item, other := open(t, path), open(t, path)
	if _, err := item.AddJob(t.Context(), Job{ID: "a", ClusterID: "c", Machine: "c", State: Finished, Record: []byte("{}")}); err != nil {
		t.Fatal(err)
	}
	files := map[string][]byte{}
	for index := range 48 {
		files[strings.Repeat("x", index+1)] = []byte(strings.Repeat("some text that takes a while \x00\x01", 128<<10))
	}
	compressing := timeToCompress(t, files)
	// patiently repeats a write that finds the registry busy, for less time than
	// the compression takes.
	patiently := func(write func() error) {
		t.Helper()
		limit := time.Now().Add(compressing / 2)
		err := write()
		for Busy(err) && time.Now().Before(limit) {
			err = write()
		}
		if err != nil {
			t.Fatalf("%v; compressing takes %v", err, compressing)
		}
	}
	done := make(chan error, 1)
	go func() { done <- item.StoreOutput(t.Context(), "a", files) }()
	for {
		select {
		case err := <-done:
			if err != nil && !Busy(err) {
				t.Fatal(err)
			}
			if err != nil {
				go func() { done <- item.StoreOutput(t.Context(), "a", files) }()
				continue
			}
			if has, err := item.HasOutput(t.Context(), "a"); !has || err != nil {
				t.Fatal(has, err)
			}
			return
		default:
			patiently(func() error {
				_, err := other.AddJob(t.Context(), Job{ID: "b", ClusterID: "c", Machine: "c", State: Waiting, Record: []byte("{}")})
				return err
			})
			patiently(func() error { return other.DropJobs(t.Context(), "b") })
		}
	}
}

func timeToCompress(t *testing.T, files map[string][]byte) time.Duration {
	t.Helper()
	start := time.Now()
	for _, data := range files {
		writer := gzip.NewWriter(io.Discard)
		if _, err := writer.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
	}
	return time.Since(start)
}

func TestEffortCountsOnlyAttempts(t *testing.T) {
	now := time.Now()
	slept := Effort{Seconds: 60, At: now.Add(-9 * time.Hour).Unix()}.Add(now)
	if slept.Seconds < 60 || slept.Seconds > 60+int64(effortPause/time.Second)+1 {
		t.Fatalf("a night counts as %d s", slept.Seconds)
	}
	if first := (Effort{}).Add(now); first.Seconds > 1 || first.At == 0 || first.Over(time.Minute) {
		t.Fatalf("a first attempt = %+v", first)
	}
	if !(Effort{Seconds: 61}).Over(time.Minute) {
		t.Fatal("61 s is not over a minute")
	}
}

func TestJobsThatStayHideNoOlderOnes(t *testing.T) {
	item := open(t, filepath.Join(t.TempDir(), "registry.db"))
	for _, id := range []string{"a", "b"} {
		if _, err := item.AddJob(t.Context(), Job{ID: id, ClusterID: "c", Machine: "c", State: Ended, Record: []byte("{}")}); err != nil {
			t.Fatal(err)
		}
	}
	later := time.Now().Add(time.Minute)
	all, err := item.EndedJobs(t.Context(), later, 0)
	if err != nil || len(all) != 2 {
		t.Fatal(all, err)
	}
	if rest, err := item.EndedJobs(t.Context(), later, all[0].Seq); err != nil || len(rest) != 1 || rest[0].ID != "b" {
		t.Fatal(rest, err)
	}
}
