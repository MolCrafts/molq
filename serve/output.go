package serve

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/MolCrafts/molq/lifecycle"
	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/registry"
	"github.com/MolCrafts/molq/scheduler"
)

const (
	// The most one file of a job may take in the registry. A larger one stays
	// where the job ran until its record goes. One answer of a Transport holds
	// this much and the names.
	outputLimit = 768 << 10
	// How long molq tries to bring in the output of a finished job.
	collectLimit  = 24 * time.Hour
	pruneInterval = time.Hour
)

// settleTime is how long the files of a job need to be complete where molq
// reads them, when that is another machine than the one that wrote them. It is a
// variable for tests.
var settleTime = time.Minute

// The files of molq in a run directory: what the job wrote, and what only the
// Scheduler of this job reads. Anything else there belongs to the user.
const (
	outputFiles = "stdout stderr gpu watchdog"
	ownFiles    = outputFiles + " launch launch.tmp exit exit.tmp allocation allocation.tmp timeout watchdog.tmp watchdog.sample"
)

// inRun enters a run directory, and only a physical one.
const inRun = `run=$1; cd -P -- "$run" 2>/dev/null && [ "$(pwd -P)" = "$run" ] || exit 2
`

// readOutputScript prints "<file> <size> +" and the content of each output
// file, or "<file> <size> -" for one that does not fit in the room left.
const readOutputScript = inRun + `room=$2 want=$3; shift 3
for d do
  [ ! -L "$d" ] && [ -d "$d" ] || continue
  for n in ` + outputFiles + `; do
    f=$d/$n
    case " ${want:-$f} " in *" $f "*) ;; *) continue;; esac
    [ ! -L "$f" ] && [ -f "$f" ] || continue
    size=$(($(wc -c < "$f"))) || exit 1
    if [ "$size" -gt "$room" ]; then printf '%s %s -\n' "$f" "$size"; continue; fi
    room=$((room - size)); printf '%s %s +\n' "$f" "$size"; head -c "$size" "$f" || exit 1
  done
done`

// removeFilesScript removes the files of molq by name, then the directories
// that are empty without them.
const removeFilesScript = inRun + `keep=$2; shift 2
for d do
  [ ! -L "$d" ] && [ -d "$d" ] || continue
  for n in ` + ownFiles + `; do
    case " $keep " in *" $d/$n "*) ;; *) rm -f -- "$d/$n" || exit 1;; esac
  done
  [ "$d" = . ] || rmdir -- "$d" 2>/dev/null
done
cd / && rmdir -- "$run" 2>/dev/null && rmdir -- "${run%/*}" 2>/dev/null && rmdir -- "${run%/*/*}" 2>/dev/null
exit 0`

// folders returns the directories of a job relative to its run directory,
// members first, so that the run directory is empty when its turn comes.
func (r jobRecord) folders() []string {
	out := make([]string, 0, len(r.Lookup.Indices)+1)
	for _, index := range r.Lookup.Indices {
		out = append(out, strconv.Itoa(index))
	}
	return append(out, ".")
}

// directories returns the same directories as absolute paths.
func (r jobRecord) directories(row registry.Job) []string {
	out := r.folders()
	for index := range out {
		out[index] = path.Join(row.Directory, out[index])
	}
	return out
}

// removeFiles deletes what molq wrote for a job, except the files in keep.
func (b *tracked) removeFiles(ctx context.Context, row registry.Job, record jobRecord, keep []string) error {
	if _, run := scheduler.RunLocation(row.Directory); run == "" {
		return nil
	}
	_, err := runFileScript(ctx, b.runner(row), true, row.Directory, removeFilesScript,
		append([]string{row.Directory, strings.Join(keep, " ")}, record.folders()...)...)
	return gone(err)
}

// gone turns the answer that there is no such directory into success.
func gone(err error) error {
	if failure, ok := err.(*protocol.Error); ok && failure.Context["reason"] == "not_found" {
		return nil
	}
	return err
}

// readOutput reads the output files of a finished job, and names the ones that
// are too large to keep.
func (b *tracked) readOutput(ctx context.Context, row registry.Job, record jobRecord) (files map[string][]byte, large []string, err error) {
	files = map[string][]byte{}
	var want []string
	for {
		data, err := runFileScript(ctx, b.runner(row), false, row.Directory, readOutputScript,
			append([]string{row.Directory, strconv.Itoa(outputLimit), strings.Join(want, " ")}, record.folders()...)...)
		if err != nil {
			return nil, nil, gone(err)
		}
		want = nil
		for len(data) > 0 {
			line, rest, ok := bytes.Cut(data, []byte("\n"))
			fields := strings.Fields(string(line))
			if !ok || len(fields) != 3 {
				return nil, nil, fmt.Errorf("unexpected output listing of %s", row.ID)
			}
			size, err := strconv.Atoi(fields[1])
			if err != nil || size < 0 || (fields[2] == "+" && size > len(rest)) {
				return nil, nil, fmt.Errorf("unexpected output listing of %s", row.ID)
			}
			switch {
			case fields[2] == "+":
				files[path.Clean(fields[0])] = bytes.Clone(rest[:size])
				rest = rest[size:]
			case size > outputLimit:
				large = append(large, fields[0])
			default:
				want = append(want, fields[0])
			}
			data = rest
		}
		if len(want) == 0 {
			return files, large, nil
		}
	}
}

// collect brings the output of finished jobs into the registry and removes what
// molq wrote for them, in the background, so that waiting jobs start meanwhile.
func (q *jobQueue) collect(ctx context.Context) {
	if !q.collecting.TryLock() {
		return
	}
	s := q.service
	rows, err := s.Registry.OpenJobs(ctx)
	groups := map[string][]registry.Job{}
	var ids []string
	for _, row := range rows {
		if row.State != registry.Finished {
			continue
		}
		if groups[row.Machine] == nil {
			ids = append(ids, row.Machine)
		}
		groups[row.Machine] = append(groups[row.Machine], row)
	}
	if err != nil || len(ids) == 0 {
		q.collecting.Unlock()
		return
	}
	q.calls.Go(func() {
		defer q.collecting.Unlock()
		defer recovered("saving output", nil)
		runBatches(len(ids), func(i int) {
			for _, row := range groups[ids[i]] {
				if !s.collectJob(ctx, row) {
					break // Out of reach: the others wait for the next round too.
				}
			}
		})
		q.nudge() // A machine may close now.
	})
}

// collectJob reports false when the target is out of reach.
func (s *Service) collectJob(ctx context.Context, row registry.Job) bool {
	record, err := readJobRecord(row)
	if err != nil {
		return true
	}
	_, item, err := s.cluster(row.ClusterID)
	if err != nil {
		_, _ = s.moveJob(ctx, row, registry.Ended, record)
		return true
	}
	if !item.receipts() && time.Since(row.ChangedAt) < settleTime {
		return true
	}
	if item.machine != nil {
		if machine, err := s.Registry.Machine(ctx, row.Machine); err != nil || machine.State != lifecycle.Open {
			if err == nil {
				_, _ = s.moveJob(ctx, row, registry.Ended, record)
			}
			return true
		}
	}
	limit := 2 * time.Minute
	if row.Alone() {
		limit += copyLimit
	}
	jobCtx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	release, err := s.acquire(jobCtx, row.Machine)
	if err != nil {
		return false
	}
	defer release()
	files, large, err := item.readOutput(jobCtx, row, record)
	if err == nil {
		err = s.Registry.StoreOutput(jobCtx, row.ID, files)
	}
	if err == nil && row.Alone() {
		err = item.fetch(jobCtx, row, large)
	}
	if err == nil {
		err = item.removeFiles(jobCtx, row, record, large)
	}
	limit = collectLimit
	if item.machine != nil {
		limit = furnishLimit // It costs something while it is open.
	}
	if err != nil && time.Since(row.ChangedAt) < limit {
		return !protocol.Transient(err)
	}
	record.Left = len(large) > 0 || err != nil
	for id, job := range record.Final {
		if err != nil { // What the job left may be incomplete: say so.
			job.NativeDiagnostic = map[string]any{"error": asData(err)}
			record.Final[id] = job
		}
	}
	_, _ = s.moveJob(ctx, row, registry.Ended, record)
	return true
}

// prune deletes the records of jobs that ended long ago, with their output and
// what is left of their files.
func (q *jobQueue) prune(ctx context.Context) {
	if time.Since(q.pruned) < pruneInterval {
		return
	}
	q.pruned = time.Now()
	s := q.service
	rows, err := s.Registry.EndedJobs(ctx, time.Now().Add(-jobRetention))
	if err != nil {
		return
	}
	var ids []string
	for _, row := range rows {
		record, err := readJobRecord(row)
		if err == nil && record.Left {
			if _, item, err := s.cluster(row.ClusterID); err == nil {
				if release, err := s.acquire(ctx, row.ClusterID); err == nil {
					err = item.removeFiles(ctx, row, record, nil)
					release()
					if protocol.Transient(err) && time.Since(row.ChangedAt) < 2*jobRetention {
						continue // Out of reach now; tried again for as long as it was kept.
					}
				}
			}
		}
		ids = append(ids, row.ID)
	}
	_ = s.Registry.DropJobs(ctx, ids...)
}

// recorded returns the job of this registry behind an observed one.
func (s *Service) recorded(ctx context.Context, job scheduler.Job) (registry.Job, jobRecord, error) {
	run := job.RunID
	if job.Workdir != nil && run == "" {
		_, run = scheduler.RunLocation(*job.Workdir)
	}
	row, err := s.Registry.Job(ctx, queuePrefix+run)
	if err != nil {
		return row, jobRecord{}, err
	}
	record, err := readJobRecord(row)
	return row, record, err
}

// onRecord returns how the jobs of refs ended, by native ID, for those that did.
func (s *Service) onRecord(ctx context.Context, refs []map[string]any) map[string]scheduler.Job {
	out := map[string]scheduler.Job{}
	ends := map[string]map[string]scheduler.Job{}
	for _, ref := range refs {
		run := stringField(ref["run_id"])
		known, ok := ends[run]
		if !ok {
			row, err := s.Registry.Job(ctx, queuePrefix+run)
			if err == nil && row.ClusterID == ref["cluster_id"] {
				record, _ := readJobRecord(row)
				known = record.ends(row)
			} else if err != nil && !errors.Is(err, os.ErrNotExist) {
				continue
			}
			ends[run] = known
		}
		id := stringField(ref["native_id"])
		if job, ok := known[id]; ok && matchesRef(job, ref) {
			out[id] = job
		}
	}
	return out
}
