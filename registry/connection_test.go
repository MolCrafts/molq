package registry

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

// The driver drops a connection whose call was cancelled. The next one must keep
// foreign_keys, or output outlives its job for good.
func TestSettingsSurviveACancelledCall(t *testing.T) {
	r, err := Open(filepath.Join(t.TempDir(), "registry.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, err := r.AddJob(t.Context(), Job{ID: "molq-a", ClusterID: "c", Machine: "c", Directory: "/d", State: Ended, Record: []byte("{}")}); err != nil {
		t.Fatal(err)
	}
	if err := r.StoreOutput(t.Context(), "molq-a", map[string][]byte{"stdout": []byte("x")}); err != nil {
		t.Fatal(err)
	}
	for i := range 600 {
		ctx, cancel := context.WithTimeout(t.Context(), time.Duration(i%300*10)*time.Microsecond)
		_, _ = r.OpenJobs(ctx)
		_, _ = r.Machines(ctx)
		cancel()
	}
	for name, want := range map[string]int{"foreign_keys": 1, "busy_timeout": 100, "synchronous": 2} {
		var got int
		if err := r.db.QueryRow("PRAGMA " + name).Scan(&got); err != nil || got != want {
			t.Errorf("%s = %d, %v, want %d", name, got, err, want)
		}
	}
	if err := r.DropJobs(t.Context(), "molq-a"); err != nil {
		t.Fatal(err)
	}
	var left int
	if err := r.db.QueryRow("SELECT count(*) FROM job_output").Scan(&left); err != nil || left != 0 {
		t.Fatalf("output without a job: %d, %v", left, err)
	}
}
