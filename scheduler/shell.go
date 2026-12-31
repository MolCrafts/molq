package scheduler

import (
	"context"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/MolCrafts/molq/protocol"
	"github.com/MolCrafts/molq/transport"
)

// Shell runs a detached Bash allocation and reads its original project receipts.
type Shell struct {
	core
	state string // where a shared capacity keeps its tickets, as shell text
}

// NewShell binds one Shell destination.
func NewShell(target transport.Transport, cluster map[string]any) *Shell {
	return &Shell{core: core{transport: target, cluster: cluster}, state: "/tmp/molq-$(id -u)"}
}

func (s *Shell) Receipts() bool { return true }

func (s *Shell) Validate(spec map[string]any) error {
	if _, _, shared := s.capacity(); shared {
		if err := s.validateCapacity(spec); err != nil {
			return err
		}
	} else if nonempty(spec["resources"]) || nonempty(spec["scheduling"]) {
		return unsupported("Shell targets without a declared capacity do not provide formal allocation resources or scheduling")
	}
	return s.validate(spec)
}

func (s *Shell) Render(spec map[string]any, directory string) (string, error) {
	body, err := RenderExecution(spec, s.launch)
	if err != nil {
		return "", err
	}
	functions, waiting, release := "", "", ""
	if _, _, shared := s.capacity(); shared {
		functions, release = capacityFunctions, "  molq_release\n"
		name, _ := mapAny(spec["scheduling"])["name"].(string)
		waiting = `printf '%s - - %s\n' "$(date +%s)" ` + quote(name) + ` > "$receipt_dir/allocation" || exit 126` + "\n"
	}
	return `#!/usr/bin/env bash
exec 3<&-
umask 077
receipt_dir=` + quote(directory) + `
` + processFunctions + `start=$(molq_start $$) && [ -n "$start" ] && machine=$(molq_machine) && [ -n "$machine" ] || exit 126
` + functions + `finish() {
  code=$?
  trap - EXIT
` + release + `  if [ "${termination:-exit}" = signal ] && [ -e "$receipt_dir/timeout" ]; then termination=timeout; fi
  printf '%s\n%s\n%s\n' "$code" "${termination:-exit}" "$(date +%s)" > "$receipt_dir/exit.tmp" &&
    mv -- "$receipt_dir/exit.tmp" "$receipt_dir/exit"
}
trap finish EXIT
trap 'termination=signal; exit 143' TERM
trap 'termination=signal; exit 130' INT
` + waiting + `printf '%s\n%s\n%s\n' "$$" "$start" "$machine" > "$receipt_dir/launch.tmp" &&
  mv -- "$receipt_dir/launch.tmp" "$receipt_dir/launch" || exit 126
cd -- "$receipt_dir" || exit 126
` + s.allocationLines(spec) + `umask "${1:-022}" # the receipts are private; the job's own files follow the account
` + body, nil
}

func (s *Shell) Submit(ctx context.Context, spec map[string]any, directory string) (Job, error) {
	script, err := s.Render(spec, directory)
	if err != nil {
		return Job{}, err
	}
	if err := s.prepareRun(ctx, directory, nil); err != nil {
		return Job{}, err
	}
	// Bash job control gives the detached allocation its own process group.
	// The child opens and unlinks the staging file before interpreting it.
	launch := "molq_umask=$(umask)\n" + stageScript + `
exec 4>"$2/stdout" 5>"$2/stderr" || exit 1
set -m
nohup bash -c 'exec 3<"$1" || exit 126
rm -- "$1" || exit 126
exec bash /dev/fd/3 "$2"' bash "$molq_script" "$molq_umask" </dev/null >&4 2>&5 4>&- 5>&- &
trap - EXIT
`
	if _, err := s.native(ctx, []string{"bash", "-c", launch, "bash", strconv.Itoa(len(script)), directory}, true, []byte(script), true); err != nil {
		return Job{}, err
	}
	project, identity := RunLocation(directory)
	for range 40 {
		jobs, err := s.QueryMany(ctx, []string{identity}, project)
		if err != nil {
			return Job{}, submissionUnknown(identity)
		}
		if job, ok := jobs[identity]; ok {
			return job, nil
		}
		select {
		case <-ctx.Done():
			return Job{}, submissionUnknown(identity)
		case <-time.After(25 * time.Millisecond):
		}
	}
	return Job{}, submissionUnknown(identity)
}

// noProcess is the RawState of a job that left no exit receipt and has no
// process any more on its own machine.
const noProcess = "NO_PROCESS"

func hostOf(machine string) string {
	name, _, _ := strings.Cut(machine, "#")
	return name
}

const shellProjectPath = `project=${root%/.molq/jobs}
[ "$(cd -P -- "$project" 2>/dev/null && pwd -P)" = "$project" ] &&
  [ ! -L "${root%/*}" ] && [ ! -L "$root" ]`

const shellRunPath = `d="$root/$id"
[ ! -L "${root%/*}" ] && [ ! -L "$root" ] && [ ! -L "$d" ] && [ -d "$d" ]`

const shellLaunchReceipt = `[ ! -L "$d/launch" ] && [ -f "$d/launch" ] || return 1
{ IFS= read -r pid && IFS= read -r start && IFS= read -r machine; } < "$d/launch" || return 1
case "$pid" in ''|*[!0-9]*) return 1;; esac
[ "$pid" -gt 1 ] && [ -n "$start" ] && [ -n "$machine" ]`

func (s *Shell) QueryMany(ctx context.Context, ids []string, projectRoot string) (map[string]Job, error) {
	jobs := make(map[string]Job, len(ids))
	if len(ids) == 0 {
		return jobs, nil
	}
	if projectRoot == "" {
		return nil, protocol.Fail("INVALID_INPUT", "Shell query requires a project root", nil)
	}
	args := []string{"sh", "-c", processFunctions + `root=$1; shift
` + shellProjectPath + ` || exit 0
current_machine=$(molq_machine) || exit 1
` + s.keepTickets() + `# Where ps has to be asked, one process list answers for every live job. A process
# that the list lacks may have started after it, so that one is asked about again.
alive='|'
[ -r /proc/self/stat ] || alive="|$(TZ=UTC0 LC_ALL=C ps -A -o pid=,lstart= | awk '{ pid = $1; $1 = ""; sub(/^ /, ""); gsub(/ /, "_"); printf "%s utc-%s|", pid, $0 }')"
read_launch() {
` + shellLaunchReceipt + `
}
listed_alive() {
  case "$alive" in *"|$pid $start|"*) return 0;; esac
  is_alive
}
for id do
  ` + shellRunPath + ` || continue
  read_launch || continue
  code=; state=unknown; submitted=; started=; ended=; name=
  if [ ! -L "$d/allocation" ] && [ -f "$d/allocation" ]; then
    IFS=' ' read -r submitted started cpus name < "$d/allocation"
  fi
  if [ ! -L "$d/exit" ] && [ -f "$d/exit" ]; then
    { IFS= read -r code && IFS= read -r termination; IFS= read -r ended; } < "$d/exit"
    case "$termination:$code" in
      exit:0) state=succeeded;;
      exit:*) state=failed;;
      signal:130|signal:143) state=cancelled;;
      timeout:143) state=timed_out;;
      *) continue;;
    esac
  elif molq_here "$machine" "$current_machine"; then
    if listed_alive; then state=running; fi
  else
    # The version before wrote only the name, which a laptop changes at times.
    case "$machine" in *#*) state=elsewhere;; *) if listed_alive; then state=running; else state=elsewhere; fi;; esac
  fi
  if [ "$state" = running ] && [ "$started" = - ]; then state=queued; fi
  printf '%s|%s|%s|%s|%s|%s|%s|%s|%s|%s\n' "$id" "$pid" "$start" "$machine" "$state" "$code" "$submitted" "${started#-}" "$ended" "$name"
done
`, "sh", path.Join(projectRoot, ProjectJobs)}
	for _, id := range ids {
		if !runIdentity.MatchString(id) {
			return nil, protocol.Fail("INVALID_INPUT", "Invalid Shell run identity", nil)
		}
		args = append(args, id)
	}
	output, err := s.native(ctx, args, false, nil, false)
	if err != nil {
		return nil, err
	}
	for _, line := range strings.Split(strings.TrimSuffix(output, "\n"), "\n") {
		if line == "" {
			continue
		}
		parts := strings.SplitN(line, "|", 10)
		if len(parts) != 10 {
			return nil, protocol.Fail("SCHEDULER_UNAVAILABLE", "Invalid Shell receipt", nil)
		}
		id, pid, start, machine, state, code := parts[0], parts[1], parts[2], parts[3], parts[4], parts[5]
		var exitCode *int
		if code != "" {
			value, err := strconv.Atoi(code)
			if err != nil || value < 0 || value > 255 {
				return nil, protocol.Fail("SCHEDULER_UNAVAILABLE", "Invalid Shell exit receipt", nil)
			}
			exitCode = &value
		}
		dir := path.Join(projectRoot, ProjectJobs, id)
		job := Job{
			NativeID: id, Incarnation: pid + ":" + start + ":" + machine, State: state, Source: "shell_receipt",
			RawState: state, ExitCode: exitCode, Workdir: &dir, ProjectRoot: projectRoot, RunID: id,
			StdoutPath: strPtr(path.Join(dir, "stdout")), StderrPath: strPtr(path.Join(dir, "stderr")),
			SubmittedAt: epochTime(parts[6]), StartedAt: epochTime(parts[7]), EndedAt: epochTime(parts[8]),
			Name: strPtr(parts[9]),
		}
		switch state {
		case "elsewhere":
			job.State, job.RawState = "unknown", OtherHost
			job.NativeDiagnostic = map[string]any{"host": hostOf(machine)}
		case "unknown":
			job.RawState = noProcess
		}
		job.FailureReason = map[string]string{"cancelled": "cancelled", "timed_out": "timeout"}[state]
		jobs[id] = job
	}
	return jobs, nil
}

func epochTime(text string) *string {
	seconds, err := strconv.ParseInt(text, 10, 64)
	if err != nil || seconds <= 0 {
		return nil
	}
	return strPtr(time.Unix(seconds, 0).UTC().Format(time.RFC3339))
}

func (s *Shell) List(ctx context.Context, projectRoot string) ([]Job, error) {
	if projectRoot == "" {
		if _, _, shared := s.capacity(); shared {
			return s.listAll(ctx)
		}
		return nil, protocol.Fail("INVALID_INPUT", "Shell listing requires project_root", nil)
	}
	output, err := s.native(ctx, []string{"sh", "-c", `root=$1
` + shellProjectPath + ` || exit 1
count=0
for d in "$root"/*; do
  [ ! -L "$d" ] && [ -d "$d" ] && [ -f "$d/launch" ] && [ ! -e "$d/exit" ] || continue
  printf '%s\n' "${d##*/}"
  count=$((count+1))
  [ "$count" -le 1024 ] || break
done`, "sh", path.Join(projectRoot, ProjectJobs)}, false, nil, false)
	if err != nil {
		return nil, err
	}
	var ids []string
	for _, id := range strings.Fields(output) {
		if runIdentity.MatchString(id) {
			ids = append(ids, id)
		}
	}
	if len(ids) > 1024 {
		return nil, protocol.Fail("PARTIAL_FAILURE", "Shell active receipt scope exceeds 1024; query explicit refs", nil)
	}
	jobs, err := s.QueryMany(ctx, ids, projectRoot)
	if err != nil {
		return nil, err
	}
	result := make([]Job, 0, len(jobs))
	for _, id := range ids {
		if job, ok := jobs[id]; ok {
			result = append(result, job)
		}
	}
	return result, nil
}

func (s *Shell) History(ctx context.Context, ids []string) (map[string]Job, error) {
	return nil, unsupported("Shell history requires project-qualified refs")
}

func (s *Shell) Cancel(ctx context.Context, job Job) (map[string]any, error) {
	if Terminal(job.State) {
		return map[string]any{"outcome": "already_terminal"}, nil
	}
	if job.ProjectRoot == "" || !runIdentity.MatchString(job.NativeID) {
		return nil, protocol.Fail("JOB_IDENTITY_UNVERIFIABLE", "Shell run location unavailable", nil)
	}
	const elsewhere = 4
	script := processFunctions + `root=$1; id=$2
` + shellProjectPath + ` || exit 2
` + shellRunPath + ` || exit 2
[ ! -e "$d/exit" ] || exit 2
read_launch() {
` + shellLaunchReceipt + `
}
read_launch && [ "$pid:$start:$machine" = "$3" ] || exit 2
if ! molq_here "$machine" "$(molq_machine)"; then
  case "$machine" in *#*) false;; *) is_alive;; esac || { printf '%s\n' "${machine%%#*}" >&2; exit ` + strconv.Itoa(elsewhere) + `; }
fi
is_alive || exit 3
[ "$(ps -A -o pid=,pgid= | awk -v pid="$pid" '$1 == pid { print $2 }')" = "$pid" ] || exit 3
before=$(molq_members "$pid")
kill -TERM -- "-$pid" || exit 3
# Whatever ignores that is killed later, by a helper that outlives this command.
set -m
{ trap '' HUP; molq_kill_rest "$pid" "$pid" "$before"; } </dev/null >/dev/null 2>&1 &
`
	_, err := s.native(ctx, []string{"bash", "-c", script, "bash", path.Join(job.ProjectRoot, ProjectJobs), job.NativeID, job.Incarnation}, true, nil, false)
	if item, ok := err.(*protocol.Error); ok && item.Kind == "SUBMISSION_REJECTED" {
		message := "Target cancellation was rejected"
		if item.Context["returncode"] == elsewhere {
			host := strings.TrimSpace(stringField(item.Context["stderr"]))
			item.Context["host"], message = host, "The job runs on "+host+"; cancel it through a Cluster that reaches that machine"
		}
		return nil, protocol.Fail("CANCEL_REJECTED", message, item.Context)
	}
	if err != nil {
		return nil, err
	}
	return map[string]any{"outcome": "accepted"}, nil
}
