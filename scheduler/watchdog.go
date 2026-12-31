package scheduler

import (
	"strconv"

	"github.com/MolCrafts/molq/protocol"
)

// The GPU watchdog runs inside the allocation script, beside the plan, and
// ends with it. It is not a molq service: serve never polls it. It writes two
// files to the run directory, read through logs.read streams of the same name:
//
//	gpu       tab-separated samples, one row per GPU per interval
//	watchdog  JSON verdict, rewritten after every sample
//
// Verdicts: running, not_idle (finished without an idle judgement), idle,
// terminated, unavailable. Sampling failures fail open: the verdict says
// unavailable and the job keeps running. GPUs come from CUDA_VISIBLE_DEVICES,
// which the batch scheduler sets for the allocation. Without it, record
// samples every GPU nvidia-smi lists ("devices": "all") and terminate stays
// unavailable, so a job is never stopped on another job's GPUs.
//
// nvidia-smi runs as a child the sampler waits on, so stopping the sampler
// never waits for a hung query, and its output goes to a file so an empty
// or unreadable answer is never mistaken for an idle sample.
const watchdogFunctions = `molq_wd_verdict() {
  local first=null reason=null
  [ -z "$molq_wd_idle_at" ] || first="\"$molq_wd_idle_at\""
  [ -z "$molq_wd_reason" ] || reason="\"$molq_wd_reason\""
  printf '{"verdict":"%s","devices":"%s","action":"%s","interval_seconds":%s,"grace_seconds":%s,"idle_below_percent":%s,"idle_seconds":%s,"samples":%s,"idle_at":%s,"reason":%s,"updated_at":"%s"}\n' \
    "$molq_wd_state" "$molq_wd_devices" "$molq_wd_action" "$molq_wd_interval" "$molq_wd_grace" \
    "$molq_wd_below" "$molq_wd_idle_for" "$molq_wd_samples" "$first" "$reason" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    > "$molq_wd_dir/watchdog.tmp" && mv -f -- "$molq_wd_dir/watchdog.tmp" "$molq_wd_dir/watchdog"
}
molq_wd_unavailable() {
  molq_wd_state=unavailable molq_wd_reason=$1
  rm -f -- "$molq_wd_dir/watchdog.sample"
  molq_wd_verdict
}
molq_wd_stop() {
  [ -z "$molq_wd_child" ] || kill "$molq_wd_child" 2>/dev/null
  rm -f -- "$molq_wd_dir/watchdog.sample"
  [ "$molq_wd_state" != running ] || molq_wd_state=not_idle
  molq_wd_verdict
  exit 0
}
molq_wd_terminate() {
  local group before
  group=$(ps -o pgid= -p "$$" 2>/dev/null | tr -d '[:space:]')
  if [ "$group" != "$$" ]; then
    molq_wd_state=idle molq_wd_reason="terminate unavailable: job script does not lead its process group"
    molq_wd_verdict
    return
  fi
  molq_wd_state=terminated
  molq_wd_verdict
  before=$(molq_members "$$")
  trap '' TERM
  kill -TERM -- -"$$"
  molq_kill_rest "$$" "$(exec sh -c 'echo "$PPID"')" "$before" # BASHPID needs bash 4
}
molq_wd_sample() {
  local now index uuid util used total rows=0
  nvidia-smi "$@" --query-gpu=index,uuid,utilization.gpu,memory.used,memory.total --format=csv,noheader,nounits \
    > "$molq_wd_dir/watchdog.sample" 2>/dev/null & molq_wd_child=$!
  wait "$molq_wd_child" || { molq_wd_child=; molq_wd_unavailable "nvidia-smi query failed"; return 1; }
  molq_wd_child= now=$(date -u +%Y-%m-%dT%H:%M:%SZ) molq_wd_busy=0
  while IFS=', ' read -r index uuid util used total; do
    case $util in ""|*[!0-9]*) molq_wd_unavailable "GPU utilization not reported"; return 1 ;; esac
    printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$now" "$index" "$uuid" "$util" "$used" "$total" >> "$molq_wd_dir/gpu"
    [ "$util" -lt "$molq_wd_below" ] || molq_wd_busy=1
    rows=$((rows + 1))
  done < "$molq_wd_dir/watchdog.sample"
  rm -f -- "$molq_wd_dir/watchdog.sample"
  [ "$rows" -gt 0 ] || { molq_wd_unavailable "nvidia-smi listed no GPU"; return 1; }
  molq_wd_now=$now molq_wd_samples=$((molq_wd_samples + 1))
}
molq_watchdog() {
  molq_wd_dir=$PWD molq_wd_state=running molq_wd_reason= molq_wd_idle_at= molq_wd_samples=0 molq_wd_child= molq_wd_devices=all
  trap molq_wd_stop TERM
  local started=$SECONDS idle_since=
  local -a select=()
  if [ -n "${CUDA_VISIBLE_DEVICES+set}" ]; then
    case $CUDA_VISIBLE_DEVICES in
      ""|-1|NoDevFiles) molq_wd_unavailable "no visible GPU"; return ;;
      *[!A-Za-z0-9,:_-]*) molq_wd_unavailable "unrecognized CUDA_VISIBLE_DEVICES"; return ;;
    esac
    molq_wd_devices=$CUDA_VISIBLE_DEVICES
    select=(-i "$CUDA_VISIBLE_DEVICES")
  elif [ "$molq_wd_action" = terminate ]; then
    molq_wd_unavailable "terminate requires CUDA_VISIBLE_DEVICES from the allocation"
    return
  fi
  # A verdict that cannot be written cannot be read either; stop quietly.
  molq_wd_verdict || return
  printf 'time\tindex\tuuid\tutilization_percent\tmemory_used_mib\tmemory_total_mib\n' > "$molq_wd_dir/gpu" || return
  while molq_wd_sample "${select[@]}"; do
    # Idle means every sampled GPU stayed below the threshold, after the grace period.
    if [ $((SECONDS - started)) -ge "$molq_wd_grace" ] && [ "$molq_wd_busy" -eq 0 ]; then
      idle_since=${idle_since:-$SECONDS}
      if [ "$molq_wd_state" = running ] && [ $((SECONDS - idle_since)) -ge "$molq_wd_idle_for" ]; then
        molq_wd_idle_at=$molq_wd_now
        if [ "$molq_wd_action" = terminate ]; then
          molq_wd_terminate
          return
        fi
        molq_wd_state=idle
      fi
    else
      idle_since=
    fi
    molq_wd_verdict
    sleep "$molq_wd_interval" & molq_wd_child=$!
    wait "$molq_wd_child"
    molq_wd_child=
  done
}`

// watchdogRun wraps the root plan call with the GPU sampler, or returns the
// plain call when the spec has no watchdog.
func watchdogRun(execution map[string]any, root string) []string {
	gpu := mapAny(mapAny(execution["watchdog"])["gpu"])
	if len(gpu) == 0 {
		return []string{root, `exit "$?"`}
	}
	settings := "molq_wd_interval=" + intText(gpu["interval_seconds"]) +
		" molq_wd_grace=" + intText(gpu["grace_seconds"]) +
		" molq_wd_below=" + intText(gpu["idle_below_percent"]) +
		" molq_wd_idle_for=" + intText(gpu["idle_seconds"]) +
		" molq_wd_action=" + quote(stringField(gpu["action"]))
	return []string{
		processFunctions + watchdogFunctions,
		settings,
		// A requeued attempt starts with fresh evidence.
		"rm -f -- gpu watchdog watchdog.tmp watchdog.sample",
		"molq_watchdog &",
		"molq_watchdog_pid=$!",
		root,
		"molq_code=$?",
		// Stop the sampler once its TERM trap is installed, which the first
		// verdict proves, so a short plan still gets a final verdict. The wait
		// is bounded: an unwritable run directory must not hold the allocation.
		`molq_wait=0`,
		`until [ -e watchdog ] || ! kill -0 "$molq_watchdog_pid" 2>/dev/null || [ "$molq_wait" -ge 50 ]; do sleep 0.1; molq_wait=$((molq_wait + 1)); done`,
		`kill -TERM "$molq_watchdog_pid" 2>/dev/null && wait "$molq_watchdog_pid"`,
		`exit "$molq_code"`,
	}
}

func intText(value any) string {
	number, _ := protocol.Int(value)
	return strconv.Itoa(number)
}
