package main

import (
	"fmt"
	"os"
	"strings"
)

const helpText = `molq submits, inspects, and cancels local or HPC jobs.

A cluster is a registered destination. A job is one allocation on a cluster.
The SSH host in ~/.ssh/config is how that cluster is reached. List those
separately:

  molq cluster list
  molq job list CLUSTER

Start with:
  molq --help          Show this text
  molq <command> --help
                       Show one command
  molq discover        Print the public method catalog and schemas
  molq ping            Ask the selected serve process for one hello
  molq health          Report ready or not, without explaining failures
  molq doctor          Explain a failed check: path and error

Clusters:
  molq cluster list
  molq cluster get CLUSTER
  molq cluster register --definition JSON
  molq cluster update CLUSTER --definition JSON --revision N
  molq cluster close CLUSTER [--force]
  molq cluster remove CLUSTER --revision N

Jobs:
  molq job submit CLUSTER --project-root PATH -- ARGV
  molq job submit CLUSTER --project-root PATH --spec JSON
  molq job preview CLUSTER --project-root PATH -- ARGV
  molq job list CLUSTER [--project-root PATH] [--state STATE] [--name NAME]
  molq job status --ref JSON
  molq job history CLUSTER
  molq job observe CLUSTER
  molq job cancel --ref JSON
  molq job logs --ref JSON
  molq job wait --ref JSON
  molq job queue-wait CLUSTER [--since TIME] [--until TIME]

Preferences:
  molq preset list | get NAME | set NAME --value JSON | remove NAME
  molq project list [CLUSTER]
  molq project set CLUSTER PATH --account ACCOUNT [--note TEXT]
  molq project remove CLUSTER PATH
  Add --preset NAME to job submit or preview; repeat it to stack presets.

Files:
  molq transfer [--transfer-deadline SECONDS] [RSYNC_OPTION...] SRC... DEST

Process:
  molq serve           Listen for clients. Add --stdio for one local client
  molq watch           Ask a serve process for changes on a cadence
  molq rpc METHOD      Call any public method. --params takes JSON, @file, or @-

Where data lives:
  --registry PATH      Registry database. Default: ~/.molcrafts/molq/registry.db
  --config PATH        JSON or YAML file. Only the default file may be missing
  --endpoint URL       Use a running serve process instead of a local registry
  --token TEXT         Bearer token for --endpoint
  --json               Print the JSON object even when stdout is a terminal

On a terminal, cluster list and job list print a table. A pipe, a redirect,
or --json prints one JSON object. --help is this text. --version is JSON.
watch prints one JSON-RPC notification or error per line. Exit codes are
unchanged.

JSON or @file values are the public request shapes from molq discover.
An option a command does not have is an error, never ignored, and so is an
empty value. --option=value works like --option value.
--name and --comment apply only to argv submission. With --spec, put them in
the spec. Give argv or --spec, not both. --ref is the JobRef, not the whole
submit response. Cancellation acceptance is not proof the job has stopped.
`

var commandHelp = map[string]string{
	"ping": `molq ping
  Ask the selected serve process for molq.hello. Nothing is submitted.
  Exit 0 and {"ok":true} means it answered. Any failure is the usual molq error.
  With --endpoint, ping that process. Otherwise ping the local registry.`,
	"health": `molq health
  Say whether this install is ready to use. Prints {"ok":true|false,"checks":[...]}.
  Each check is only a name and ok. A failed check is not explained here.
  Exit 0 means registry, configuration when present, and hello all passed.`,
	"doctor": `molq doctor
  Run the same checks as health and explain each one.
  A failed check includes its path and the whole error. A configuration that
  cannot be read fails hello too, and the registry is not checked then.
  Exit 0 means every check passed. Nothing is submitted.`,
	"discover": `molq discover
  Print the public method catalog, request and result schemas, and the error
  kinds with their exit codes.`,
	"cluster": `molq cluster list
  molq cluster get CLUSTER
  molq cluster register --definition JSON
  molq cluster update CLUSTER --definition JSON --revision N
  molq cluster close CLUSTER [--force]
  molq cluster remove CLUSTER --revision N

  A cluster is a destination, not an SSH host. CLUSTER is a name or id.
  --definition is a cluster object, or @file. update and remove require the
  revision you last read. On a terminal, list prints a table; --json prints
  the JSON object.
  With a lifecycle, molq opens the cluster's machine when a job is submitted,
  runs every job on it and closes it when it has been idle. list and get show
  its state. close closes it now; it refuses while jobs are unfinished.
  --force closes it in any case, also when it does not answer: jobs running
  there end as node_failure, and waiting jobs open a new machine. It closes the
  machines of jobs with their own image too, which machine.jobs lists.`,
	"image": `molq image plan CLUSTER --profile JSON [--lock JSON]
  molq image build CLUSTER --profile JSON [--lock JSON]
  molq image resolve CLUSTER REFERENCE

  Make an image that jobs can name as execution.container.image. The program in
  the cluster's "image" does it, on this computer; it defines what a profile is.
  plan builds nothing. resolve gives the digest that a tag names now. The answer
  has the reference and details; pass details as --lock to get the same image.`,
	"job": `molq job submit CLUSTER --project-root PATH [--preset NAME]... -- ARGV
  molq job submit CLUSTER --project-root PATH [--preset NAME]... --spec JSON [--request-key KEY]
  molq job preview CLUSTER --project-root PATH [--preset NAME]... [--spec JSON | -- ARGV]
  molq job list CLUSTER [--project-root PATH] [--state STATE] [--name NAME] [--limit N] [--after TOKEN]
  molq job status --ref JSON [--consistency live|bounded|cached]
  molq job history CLUSTER [--since TIME] [--until TIME] [--state STATE] [--name NAME] [--limit N]
  molq job history CLUSTER --refs JSON
  molq job observe CLUSTER [--project-root PATH] [--cursor TOKEN] [--changes-only]
  molq job cancel --ref JSON [--request-key KEY]
  molq job requeue --ref JSON
  molq job logs --ref JSON [--stream stdout|stderr|gpu|watchdog] [--offset N] [--limit N]
  molq job wait --ref JSON [--timeout SECONDS] [--interval SECONDS]
  molq job queue-wait CLUSTER [--since TIME] [--until TIME]

  CLUSTER is a name or id. list shows jobs the scheduler currently knows.
  --state may be repeated. On a terminal, list prints a table; --json prints
  the JSON object. With --limit, list ends with next_after when there are more
  jobs; give it to --after for the next page. observe --changes-only leaves out
  the snapshots and prints only what changed since --cursor. In argv mode, optional scheduling flags are --name,
  --comment, --partition and --account. Resource flags are --nodes, --tasks,
  --cpus-per-task, --memory-bytes and --time-limit-seconds. --image REFERENCE
  gives the job a machine of its own with that image. --gpu-watchdog
  JSON samples GPU utilization beside the command ({} takes the defaults;
  fields: interval_seconds, grace_seconds, idle_below_percent, idle_seconds,
  action record|terminate; terminate needs a gpu accelerator, Slurm needs
  --nodes 1). With --spec, put these fields in the spec, the
  watchdog at execution.watchdog.gpu. preview renders without submitting.
  Read the watchdog's samples and verdict with logs --stream gpu|watchdog.
  --request-key reconciles the same submit across serve restarts.
  --ref is a JobRef object, or @file.
  History times are RFC3339 with a timezone. --refs cannot be combined with
  range filters. wait polls until the job is confirmed finished or the timeout
  expires; the job keeps running if this command stops. cancel asks the
  scheduler to cancel. An accepted result is not proof the job has stopped.
  When the machine of a job with an image does not answer, cancel closes it.
  --preset applies a saved preset; see molq preset --help. preview prints the
  merged spec and an applied object naming the project binding and presets.
  queue-wait groups your own jobs by native partition, account and QoS and
  reports how long they waited (default window: the last 24 hours) plus what
  is pending now. It reports evidence only; molq never changes a request.`,
	"preset": `molq preset list
  molq preset get NAME
  molq preset set NAME --value JSON
  molq preset remove NAME

  A preset is a named request fragment, such as the resources a program needs
  on GPU nodes. --value is a JSON object, @file or @-: resources, scheduling,
  env and cwd as in cluster defaults, plus an optional "note" explaining the
  choice and an optional "cluster" that limits the preset to one destination.
  Apply presets with job submit/preview --preset NAME. Later presets override
  earlier ones; fields given in the request override all presets.`,
	"project": `molq project list [CLUSTER]
  molq project set CLUSTER PATH [--account A] [--partition P] [--qos Q] [--defaults JSON] [--note TEXT]
  molq project remove CLUSTER PATH

  A project binding applies defaults, usually the account to charge, to every
  submission on CLUSTER whose --project-root is PATH or lies under it. PATH is
  the absolute target path; the nearest bound ancestor wins. Order of
  precedence: cluster defaults, project binding, presets, then the request.`,
	"transfer": `molq transfer [--transfer-deadline SECONDS] [RSYNC_OPTION...] SRC... DEST

  rsync syntax. SRC and DEST are CLUSTER:PATH or a local PATH, the way rsync
  reads HOST:PATH: a colon before the first slash names a registered cluster.
  CLUSTER:relative is relative to that login's home; a local PATH is resolved
  against this shell's directory. A trailing slash is passed to rsync as is.
  --transfer-deadline sets the total copy limit (1–3600 seconds, default 90).
  rsync's own --timeout is passed through. -e/--rsh, --rsync-path,
  -M/--remote-option and daemon options are
  owned by the cluster transport and rejected. Only one side may be remote.

  molq transfer --transfer-deadline 600 -av ./project/ hpc:/scratch/you/project/
  molq transfer -a hpc:runs/out.xyz .`,
	"rpc": `molq rpc METHOD [--params JSON]
  Call one public method. --params is a JSON object, @file, or @- for stdin.
  Method names and fields come from molq discover.`,
	"serve": `molq serve [--host ADDR] [--port N] [--registry PATH] [--config PATH]
  molq serve --stdio [--registry PATH] [--config PATH]
  Serve clients. Without --stdio, listen for HTTP and WebSocket.
  --host and --port override the configuration for this start.
  --stdio speaks JSON-RPC on stdin and stdout, and ends with stdin.
  SIGINT or SIGTERM lets running calls finish for up to 30 seconds; a second
  signal ends the process at once.`,
	"watch": `molq watch [--cluster NAME] [--project-root PATH] [--interval SECONDS] [--once]
  Periodically ask the serve process for changes.
  --cluster may be repeated. The interval and notification target otherwise
  come from the configuration file. When --config is omitted, that file is
  ~/.molcrafts/molq/config.json if it exists.`,
}

func printHelp(args []string) {
	text := helpText
	if len(args) > 0 {
		name := args[0]
		if name == "help" && len(args) > 1 {
			name = args[1]
		}
		if name == "--help" || name == "-h" {
			name = ""
		}
		if specific, ok := commandHelp[name]; ok && name != "" && name != "help" {
			text = specific
		}
	}
	fmt.Fprintln(os.Stdout, strings.TrimSpace(text))
}

func wantsHelp(args []string) bool {
	if len(args) == 0 {
		return true
	}
	if args[0] == "transfer" {
		// rsync reads -h as --human-readable unless it stands alone.
		return len(args) == 1 || args[1] == "--help" || len(args) == 2 && args[1] == "-h"
	}
	for _, arg := range args {
		if arg == "--" {
			break
		}
		if arg == "--help" || arg == "-h" {
			return true
		}
	}
	return args[0] == "help"
}
