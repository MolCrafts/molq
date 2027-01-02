package scheduler

import (
	"context"
	"math/big"
	"strconv"
	"strings"

	"github.com/MolCrafts/molq/protocol"
)

// A Shell target with a declared capacity shares one machine between jobs. The
// jobs do it themselves: molq starts each one at once, and the job waits on the
// target for its turn, so no daemon runs there and a stopped serve process
// changes nothing. The state lives in /tmp/molq-<uid> of that machine, one
// ticket per job, and is gone after a reboot like the jobs themselves:
//
//	w.<n>  waiting:  pid, process start, cpus, memory, run directory
//	r.<n>  running:  pid, process start, cpu list, memory, run directory
//	g.<n>  the GPUs of a running job that asked for some, as indices
//	p.<n>  the pipe a waiting job sleeps on
//
// <n> starts with the priority, highest first, then counts up, so tickets are
// served in the order of their names. It ends in "g" for a job that wants GPUs:
// those stand in a line of their own, so that a job waiting for a GPU does not
// hold up the ones that need none. The first of each line may start; the one that
// came later leaves the other the CPUs and memory it waits for. A job that starts
// or ends wakes the first of each line; the two-second timeout only covers jobs
// that were killed. A ticket
// whose process is gone counts for nothing. A job gets CPUs of its own
// (taskset), on one NUMA node when one has enough, so nproc tells a build tool
// the truth and timings do not disturb each other. With "bind": false the CPUs
// are only counted ("+<count>" in place of the list) and every job may use the
// whole machine. Memory is counted, not enforced. A target
// that declares GPUs gives each job whole ones of its own, named in
// CUDA_VISIBLE_DEVICES, which is empty for a job that asked for none. The run
// directory gets one more receipt, allocation: submission time, start time and CPU list ("-" while
// waiting) and the job name.
const capacityFunctions = `molq_ticket= molq_limit_pid=
molq_alive() { molq_ticks "$1" && [ "$molq_started" = "$2" ]; }
molq_refuse() {
  printf 'molq: %s\n' "$1" >&2
  exit 126
}
molq_allowed_cpus() {
  local list part
  list=$(taskset -pc "$$") || return 1
  for part in $(printf '%s' "${list##*: }" | tr ',' ' '); do seq "${part%-*}" "${part#*-}"; done
}
molq_pick_cpus() {
  # stdin: allowed CPUs; then topology lines "cpu,core,node". Prints a CPU list on the node with the tightest fit, else across nodes.
  awk -F, -v used="$2" '
    BEGIN { n = split(used, u, ","); for (i = 1; i <= n; i++) busy[u[i]] = 1 }
    /^#/ { next }
    NF == 1 { allowed[$1] = 1; next }
    ($1 in allowed) && !($1 in busy) { node = $3 == "" ? 0 : $3; key = sprintf("%06d %06d %06d", node, $2, $1); print key }
  ' | sort | awk -v want="$1" '
    { cpu[NR] = $3 + 0; node[NR] = $1; free[$1]++ }
    END {
      if (NR < want) exit 1
      best = ""
      for (k in free) if (free[k] >= want && (best == "" || free[k] < free[best])) best = k
      for (i = 1; i <= NR && got < want; i++) if (best == "" || node[i] == best) { printf "%s%s", got++ ? "," : "", cpu[i] }
      print ""
    }'
}
molq_wake() {
  # Opening a pipe for reading too never blocks, whoever is at the other end.
  local next woken=
  for next in "${molq_ticket%/*}"/w.*; do
    case $woken in *"[${next##*[0-9]}]"*) continue ;; esac
    woken="$woken[${next##*[0-9]}]"
    [ ! -p "${next%/w.*}/p.${next##*.}" ] || printf '\n' 1<> "${next%/w.*}/p.${next##*.}"
  done 2>/dev/null
}
molq_allocate() {
  local want=$1 memory=$2 limit=$3 memory_limit=$4 state=$5 bind=$6 want_gpus=$7 gpu_limit=$8 rank=$9 submitted name ticks number allowed
  local other pid start cpus bytes used used_count used_memory list first used_gpus gpus index line=
  local -a running part
  command -v flock >/dev/null && command -v taskset >/dev/null && [ -r /proc/self/stat ] ||
    molq_refuse "a Shell capacity needs Linux with flock and taskset (util-linux) on the target"
  mkdir -p -m 700 -- "$state" && [ ! -L "$state" ] && [ -O "$state" ] || molq_refuse "cannot use $state"
  allowed=$(molq_allowed_cpus) || molq_refuse "cannot read the CPU affinity"
  [ "$bind" = 0 ] || [ "$(printf '%s\n' "$allowed" | wc -l)" -ge "$want" ] || molq_refuse "$want CPUs asked for, the target has fewer"
  molq_ticks "$$" && ticks=$molq_started || molq_refuse "cannot read the process start"
  read -r submitted other other name < allocation || molq_refuse "cannot read the allocation receipt"
  {
    flock 9
    number=0
    [ ! -f "$state/next" ] || read -r number < "$state/next"
    printf '%s\n' "$((number + 1))" > "$state/.next" && mv -f -- "$state/.next" "$state/next"
    [ "$want_gpus" -eq 0 ] || line=g
    printf -v number '%07d%012d%s' "$rank" "$number" "$line"
    mkfifo -- "$state/p.$number"
    molq_ticket=$state/w.$number
    # Whoever finds a ticket finds it complete: one without a live process is removed.
    printf '%s %s %s %s %s\n' "$$" "$ticks" "$want" "$memory" "$PWD" > "$state/.w.$number" && mv -f -- "$state/.w.$number" "$molq_ticket"
  } 9>> "$state/lock" && exec 8<> "$state/p.$number" || molq_refuse "cannot take a ticket in $state"
  while :; do
    # Only the first job of a line looks at the machine; the others look at it.
    # What the first of the other line waits for counts as used when it came earlier.
    used_count=0 used_memory=0 pid=
    for first in "$state"/w.*; do
      [ "$first" != "$molq_ticket" ] || break
      if [ "${first##*[0-9]}" != "$line" ] && [ -n "$pid" ]; then continue; fi
      if read -r pid start cpus bytes other < "$first" && molq_alive "$pid" "$start"; then
        [ "${first##*[0-9]}" != "$line" ] || break
        used_count=$cpus used_memory=$bytes
        continue
      fi
      pid=
      rm -f -- "$first" "$state/p.${first##*.}"
    done 2>/dev/null
    if [ "$first" = "$molq_ticket" ] && {
      # The first of the other line may look at the same moment: one after the other.
      flock 9
      # Reading the topology takes seconds on a large machine, so one job reads it for all.
      if [ "$bind" != 0 ] && [ ! -s "$state/topology" ]; then
        lscpu -p=CPU,CORE,NODE > "$state/topology.tmp" && mv -f -- "$state/topology.tmp" "$state/topology" ||
          molq_refuse "lscpu failed"
      fi
      used= used_gpus=,
      for other in "$state"/r.*; do
        read -r pid start cpus bytes list < "$other" || continue
        if ! molq_alive "$pid" "$start"; then rm -f -- "$other" "$state/g.${other##*.}"; continue; fi
        [ ! -f "$state/g.${other##*.}" ] || used_gpus=$used_gpus$(cat -- "$state/g.${other##*.}"),
        used_memory=$((used_memory + bytes))
        case $cpus in
        +*) used_count=$((used_count + ${cpus#+})) ;;
        *)
          IFS=, read -ra part <<< "$cpus"
          used=$used,$cpus used_count=$((used_count + ${#part[@]}))
          ;;
        esac
      done 2>/dev/null
      gpus= index=0
      for ((other = want_gpus; other > 0 && index < gpu_limit; index++)); do
        case $used_gpus in *",$index,"*) ;; *) gpus=${gpus:+$gpus,}$index other=$((other - 1)) ;; esac
      done
      if [ "$other" -eq 0 ] && [ "$((used_count + want))" -le "$limit" ] && { [ "$memory_limit" -eq 0 ] || [ "$((used_memory + memory))" -le "$memory_limit" ]; } &&
        if [ "$bind" = 0 ]; then list=+$want; else list=$({ printf '%s\n' "$allowed"; cat -- "$state/topology"; } | molq_pick_cpus "$want" "$used"); fi; then
        # The new ticket is complete before the next job can look.
        [ -z "$gpus" ] || printf '%s\n' "$gpus" > "$state/g.$number" || molq_refuse "cannot record the GPUs"
        printf '%s %s %s %s %s\n' "$$" "$ticks" "$list" "$memory" "$PWD" > "$state/.r.$number" && mv -f -- "$state/.r.$number" "$state/r.$number" ||
          molq_refuse "cannot record the allocation"
      else
        false
      fi
    } 9>> "$state/lock"; then
      break
    fi
    read -r -t 2 -u 8 other
  done
  exec 8<&-
  rm -f -- "$molq_ticket" "$state/p.$number"
  molq_ticket=$state/r.$number
  molq_wake
  [ "$gpu_limit" -eq 0 ] || export CUDA_VISIBLE_DEVICES=$gpus
  [ "$bind" = 0 ] || taskset -pc "$list" "$$" >/dev/null || molq_refuse "cannot bind to CPUs $list"
  printf '%s %s %s %s\n' "$submitted" "$(date +%s)" "$list" "$name" > allocation.tmp && mv -f -- allocation.tmp allocation
}
molq_release() {
  # The limiter goes before its sleep, so the sleep ending is never taken for the limit.
  [ -z "$molq_limit_pid" ] || kill -KILL "$molq_limit_pid" $(ps -A -o pid=,ppid= | awk -v parent="$molq_limit_pid" '$2 == parent { print $1 }') 2>/dev/null
  [ -n "$molq_ticket" ] || return
  rm -f -- "$molq_ticket" "${molq_ticket%/*}/p.${molq_ticket##*.}" "${molq_ticket%/*}/g.${molq_ticket##*.}"
  molq_wake
}
molq_limit() {
  # Outlives the TERM it sends, to stop what ignores it; the job script itself is left to write its receipt.
  local before self=$BASHPID
  trap '' TERM
  sleep "$1" || return
  : > timeout
  before=$(molq_members "$$")
  kill -TERM -- -"$$"
  molq_kill_rest "$$" "$self" "$before"
}
`

// maxPriority is the contract's largest scheduling.priority.
const maxPriority = 1000000

// capacity returns the CPUs and memory a Shell target shares, or false.
func (s *Shell) capacity() (cpus int, memory *big.Int, ok bool) {
	declared := mapAny(s.cluster["capacity"])
	if cpus, ok = protocol.Int(declared["cpus"]); !ok {
		return 0, nil, false
	}
	return cpus, bytesOf(declared["memory_bytes"]), true
}

func bytesOf(value any) *big.Int {
	text, _ := value.(string)
	amount, ok := new(big.Int).SetString(text, 10)
	if !ok {
		return new(big.Int)
	}
	return amount
}

// gpuCapacity is the number of GPUs the target declares; zero means that molq
// leaves them alone.
func (s *Shell) gpuCapacity() int {
	gpus, _ := protocol.Int(mapAny(s.cluster["capacity"])["gpus"])
	return gpus
}

// requestedGPUs counts whole GPUs. One machine has one kind of them, so a model
// or a share of a GPU cannot be represented.
func requestedGPUs(spec map[string]any) (int, error) {
	total := 0
	items, _ := mapAny(spec["resources"])["accelerators"].([]any)
	for _, raw := range items {
		item := mapAny(raw)
		if item["kind"] != "gpu" || nonempty(item["model"]) {
			return 0, unsupported("A Shell capacity gives whole GPUs, without a model or a share")
		}
		quantity, _ := protocol.Int(item["quantity"])
		total += quantity
	}
	return total, nil
}

// request is what one job takes from the capacity. No CPU count means one.
func request(spec map[string]any) (cpus int, memory *big.Int, seconds int) {
	resources := mapAny(spec["resources"])
	cpus, tasks := 1, 1
	if value, ok := protocol.Int(resources["cpus_per_task"]); ok {
		cpus = value
	}
	if value, ok := protocol.Int(resources["tasks"]); ok {
		tasks = value
	}
	seconds, _ = protocol.Int(resources["time_limit_seconds"])
	return cpus * tasks, bytesOf(resources["memory_bytes"]), seconds
}

// validateCapacity accepts what one shared machine can represent exactly.
func (s *Shell) validateCapacity(spec map[string]any) error {
	if err := layout(spec); err != nil {
		return err
	}
	limit, memoryLimit, _ := s.capacity()
	for key, value := range mapAny(spec["resources"]) {
		switch key {
		case "cpus_per_task", "tasks", "memory_bytes", "time_limit_seconds":
		case "accelerators":
			if s.gpuCapacity() == 0 && nonempty(value) {
				return unsupported("The Shell capacity declares no GPUs")
			}
		case "nodes":
			if nodes, _ := protocol.Int(value); nodes != 1 {
				return unsupported("A Shell target is one node")
			}
		default:
			if nonempty(value) {
				return unsupported("A Shell capacity has no " + key)
			}
		}
	}
	for key, value := range mapAny(spec["scheduling"]) {
		if key != "name" && key != "priority" && nonempty(value) {
			return unsupported("A Shell capacity has no scheduling " + key)
		}
	}
	cpus, memory, _ := request(spec)
	if cpus > limit {
		return protocol.Fail("INVALID_INPUT", "The job asks for more CPUs than the target shares", map[string]any{"cpus": cpus, "capacity": limit})
	}
	if memoryLimit.Sign() > 0 && memory.Cmp(memoryLimit) > 0 {
		return protocol.Fail("INVALID_INPUT", "The job asks for more memory than the target shares", map[string]any{"memory_bytes": memory.String(), "capacity": memoryLimit.String()})
	}
	gpus, err := requestedGPUs(spec)
	if err != nil {
		return err
	}
	if gpus > s.gpuCapacity() {
		return protocol.Fail("INVALID_INPUT", "The job asks for more GPUs than the target shares", map[string]any{"gpus": gpus, "capacity": s.gpuCapacity()})
	}
	return nil
}

// allocationLines are the script lines that wait for a place and keep the time
// limit. They run in the run directory, after the launch receipt.
func (s *Shell) allocationLines(spec map[string]any) string {
	limit, memoryLimit, ok := s.capacity()
	if !ok {
		return ""
	}
	cpus, memory, seconds := request(spec)
	if memoryLimit.Sign() == 0 {
		memory = memoryLimit // nothing to count against
	}
	gpus, _ := requestedGPUs(spec) // checked by validateCapacity
	bind := "1"
	if mapAny(s.cluster["capacity"])["bind"] == false {
		bind = "0"
	}
	priority, _ := protocol.Int(mapAny(spec["scheduling"])["priority"])
	lines := []string{"molq_allocate " + strings.Join([]string{strconv.Itoa(cpus), memory.String(), strconv.Itoa(limit), memoryLimit.String(), `"` + s.state + `"`, bind, strconv.Itoa(gpus), strconv.Itoa(s.gpuCapacity()), strconv.Itoa(maxPriority - priority)}, " ")}
	if seconds > 0 {
		lines = append(lines, "molq_limit "+strconv.Itoa(seconds)+" & molq_limit_pid=$!; disown")
	}
	return strings.Join(lines, "\n") + "\n"
}

// keepTickets are the script lines that touch the state while jobs use it, so
// that a cleanup of /tmp by age does not take the tickets of a long job.
func (s *Shell) keepTickets() string {
	if _, _, shared := s.capacity(); !shared {
		return ""
	}
	return `( cd -- "` + s.state + `" && touch -c lock next topology [rwg].* ) 2>/dev/null
`
}

// listAll returns the unfinished jobs of every project sharing the target.
func (s *Shell) listAll(ctx context.Context) ([]Job, error) {
	output, err := s.native(ctx, []string{"sh", "-c", `for t in "` + s.state + `"/[wr].*; do
  [ ! -f "$t" ] || cut -d" " -f5- < "$t"
done 2>/dev/null`}, false, nil, false)
	if err != nil {
		return nil, err
	}
	projects := map[string][]string{}
	var order []string
	for _, directory := range strings.Split(output, "\n") {
		project, id := RunLocation(directory)
		if project == "" {
			continue
		}
		if projects[project] == nil {
			order = append(order, project)
		}
		projects[project] = append(projects[project], id)
	}
	result := []Job{}
	for _, project := range order {
		jobs, err := s.QueryMany(ctx, projects[project], project)
		if err != nil {
			return nil, err
		}
		for _, id := range projects[project] {
			if job, ok := jobs[id]; ok && !Terminal(job.State) {
				result = append(result, job)
				delete(jobs, id) // a ticket can be seen twice while it changes from waiting to running
			}
		}
	}
	return result, nil
}
