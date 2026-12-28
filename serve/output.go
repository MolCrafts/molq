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
	"sync"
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
	// How long molq keeps trying to bring in the output of a finished job.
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
	ownFiles    = outputFiles + " launch launch.tmp exit exit.tmp allocation allocation.tmp timeout watchdog.tmp watchdog.sample scheduler.log"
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
    room=$((room - size)); printf '%s %s +\n' "$f" "$size"
    [ "$size" -eq 0 ] || head -c "$size" "$f" || exit 1 # BSD head refuses 0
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
			return nil, nil, err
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
	if clusterGone(err) {
		record.incomplete(err)
		_, _ = s.moveJob(ctx, row, registry.Ended, record)
		return true
	}
	if err != nil {
		return false
	}
	if !item.Receipts() && time.Since(row.ChangedAt) < settleTime {
		return true
	}
	if item.machine != nil {
		if machine, err := s.Registry.Machine(ctx, row.Machine); err != nil || machine.State != lifecycle.Open {
			if err == nil {
				record.incomplete(machineLost(machine))
				_, _ = s.moveJob(ctx, row, registry.Ended, record)
			}
			return true
		}
	}
	start, limit := time.Now(), 2*time.Minute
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
	if missing := gone(err) != err; missing {
		// Or a crash came between removing the files and writing that down.
		if stored, storeErr := s.Registry.HasOutput(jobCtx, row.ID); storeErr == nil && !stored {
			record.incomplete(protocol.Fail("FILE_UNAVAILABLE", "The run directory was missing when the output was to be saved", map[string]any{"path": row.Directory}))
			record.Left = true // It may come back, like a filesystem that is mounted again.
			_, _ = s.moveJob(ctx, row, registry.Ended, record)
			return true
		}
		err = nil
	}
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
	if err != nil {
		if ctx.Err() != nil {
			return false // serve is stopping, and this was no attempt.
		}
		if record.Saving = record.Saving.Add(start); !record.Saving.Over(limit) {
			_, _ = s.moveJob(ctx, row, registry.Finished, record)
			return !later(err)
		}
	}
	record.Left = len(large) > 0 || err != nil
	if err != nil {
		record.incomplete(err)
	}
	_, _ = s.moveJob(ctx, row, registry.Ended, record)
	return true
}

// machineLost says what became of the machine of a job.
func machineLost(machine registry.Machine) error {
	context := map[string]any{}
	if machine.Reason != "" {
		context["reason"] = machine.Reason
	}
	return protocol.Fail("TRANSPORT_UNAVAILABLE", "The machine closed before the output of the job was saved", context)
}

// incomplete says in the end of a job why its output may be missing.
func (r *jobRecord) incomplete(reason error) {
	for id, job := range r.Final {
		diagnostic := cloneMap(job.NativeDiagnostic)
		diagnostic["error"] = asData(reason)
		job.NativeDiagnostic = diagnostic
		r.Final[id] = job
	}
}

// lostOutput returns what incomplete wrote about one member, or nil.
func (r jobRecord) lostOutput(id string) map[string]any {
	return mapValue(r.Final[id].NativeDiagnostic["error"])
}

// prune deletes the records of jobs that ended long ago, with their output and
// what is left of their files. It asks their hosts in the background, so that no
// waiting job waits for one that is gone.
func (q *jobQueue) prune(ctx context.Context) {
	if time.Since(q.pruned) < pruneInterval || !q.pruning.TryLock() {
		return
	}
	q.pruned = time.Now()
	q.calls.Go(func() {
		defer q.pruning.Unlock()
		defer recovered("deleting old records", nil)
		unreachable := map[string]bool{}
		for last := int64(0); ctx.Err() == nil; {
			rows, err := q.service.Registry.EndedJobs(ctx, time.Now().Add(-jobRetention), last)
			if err != nil || len(rows) == 0 {
				return
			}
			last = rows[len(rows)-1].Seq
			q.service.pruneJobs(ctx, rows, unreachable)
		}
	})
}

// pruneJobs asks no Cluster again that did not answer; unreachable has those.
func (s *Service) pruneJobs(ctx context.Context, rows []registry.Job, unreachable map[string]bool) {
	needed, err := s.dependedOn(ctx)
	if err != nil {
		return
	}
	var ids []string
	groups, clusters := map[string][]registry.Job{}, []string{}
	for _, row := range rows {
		record, err := readJobRecord(row)
		switch {
		case needed[row.ID]:
		case err != nil || !record.Left:
			ids = append(ids, row.ID)
		default:
			if groups[row.ClusterID] == nil {
				clusters = append(clusters, row.ClusterID)
			}
			groups[row.ClusterID] = append(groups[row.ClusterID], row)
		}
	}
	var mu sync.Mutex
	runBatches(len(clusters), func(i int) {
		mu.Lock()
		silent := unreachable[clusters[i]]
		mu.Unlock()
		var done []string
		for _, row := range groups[clusters[i]] {
			over := false
			if !silent {
				record, _ := readJobRecord(row)
				over, silent = s.clearLeft(ctx, row, record)
			}
			// A host out of reach has as long again as the record was kept.
			if over || (silent && ctx.Err() == nil && time.Since(row.ChangedAt) >= 2*jobRetention) {
				done = append(done, row.ID)
			}
		}
		mu.Lock()
		defer mu.Unlock()
		unreachable[clusters[i]] = silent
		ids = append(ids, done...)
	})
	_ = s.Registry.DropJobs(ctx, ids...)
}

// dependedOn returns the jobs that unfinished ones name: a waiting job still has
// to learn the native ID of those from their records.
func (s *Service) dependedOn(ctx context.Context) (map[string]bool, error) {
	rows, err := s.Registry.OpenJobs(ctx)
	out := map[string]bool{}
	for _, row := range rows {
		record, _ := readJobRecord(row)
		for _, id := range record.dependencies() {
			out[id] = true
		}
	}
	return out, err
}

// clearLeft removes the files that stayed where a job ran. It reports whether
// that is done, so that the record may go, and whether the target is out of
// reach. Neither holds when the job turned out not to be over.
func (s *Service) clearLeft(ctx context.Context, row registry.Job, record jobRecord) (done, silent bool) {
	_, item, err := s.cluster(row.ClusterID)
	if err != nil {
		return clusterGone(err), false
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	release, err := s.acquire(ctx, row.ClusterID)
	if err != nil {
		return false, true
	}
	defer release()
	followed, err := item.followAgain(ctx, row, record)
	if followed {
		return false, false
	}
	if err == nil {
		err = item.removeFiles(ctx, row, record, nil)
	}
	return !later(err), later(err)
}

// followAgain takes up a job that its Scheduler had stopped reporting, if it
// does report it now.
func (b *tracked) followAgain(ctx context.Context, row registry.Job, record jobRecord) (bool, error) {
	var natives []string
	for public, native := range record.Natives {
		if _, ended := record.Final[public]; !ended {
			natives = append(natives, native.ID)
		}
	}
	if len(natives) == 0 {
		return false, nil
	}
	project, _ := scheduler.RunLocation(row.Directory)
	jobs, err := b.at(row, record).QueryMany(ctx, natives, project)
	if err != nil {
		return false, err
	}
	state := registry.Active
	live, missing, _ := record.observe(jobs, b.Receipts())
	if !live {
		if missing {
			return false, nil
		}
		state = registry.Finished // It ended meanwhile, and its output is there.
	}
	record.Lost, record.Left = false, false
	_, err = b.service.moveJob(ctx, row, state, record)
	return true, err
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
