package scheduler

// processFunctions identify processes and machines, in POSIX sh.
//
// molq_start PID prints when a process started, so that a number used again is
// not taken for the job: the kernel's own count where there is a /proc, else the
// time that ps shows, in UTC. Both are the same for every caller; the text of ps
// in the caller's time zone, which the version before wrote, is not.
//
// molq_machine prints the name of this machine, and on macOS, where the name
// follows the network, the ID of its current start as well.
//
// molq_kill_rest GROUP SPARED BEFORE kills, ten seconds after a TERM, what is
// left of a job's process group. The job script leads the group and is left to
// write its receipt. BEFORE, from molq_members, proves that the group is still
// the same one.
const processFunctions = `molq_ticks() {
  { IFS= read -r molq_line < "/proc/$1/stat"; } 2>/dev/null || return 1
  set -- ${molq_line##*) }
  [ "$1" != Z ] || return 1
  shift 19
  molq_started=$1
}
molq_start() {
  if [ -r /proc/self/stat ]; then
    molq_ticks "$1" && printf 'ticks-%s\n' "$molq_started"
  else
    TZ=UTC0 LC_ALL=C ps -p "$1" -o lstart= 2>/dev/null | awk 'NF { $1 = $1; gsub(/ /, "_"); print "utc-" $0 }'
  fi
}
molq_machine() {
  set -- "$(uname -n)" "$(sysctl -n kern.bootsessionuuid 2>/dev/null)"
  [ -n "$1" ] && printf '%s%s\n' "$1" "${2:+#$2}"
}
molq_here() {
  [ "${1%%#*}" != "${2%%#*}" ] || return 0
  case "$1" in *#*) [ "${1#*#}" = "${2#*#}" ];; *) false;; esac
}
is_alive() {
  case "$start" in
  ticks-*|utc-*) [ "$(molq_start "$pid")" = "$start" ];;
  *) [ "$(LC_ALL=C ps -p "$pid" -o lstart= 2>/dev/null)" = "$start" ];;
  esac
}
molq_group() {
  ps -A -o pid=,pgid= | awk -v group="$1" '$2 == group { print $1 }'
}
molq_members() {
  for molq_pid in $(molq_group "$1"); do printf '%s:%s\n' "$molq_pid" "$(molq_start "$molq_pid")"; done
}
molq_kill_rest() {
  sleep 10
  for molq_seen in $3; do
    [ -n "${molq_seen#*:}" ] && [ "$(molq_start "${molq_seen%%:*}")" = "${molq_seen#*:}" ] || continue
    for molq_pid in $(molq_group "$1"); do
      [ "$molq_pid" = "$1" ] || [ "$molq_pid" = "$2" ] || kill -KILL "$molq_pid" 2>/dev/null
    done
    return
  done
}
`
