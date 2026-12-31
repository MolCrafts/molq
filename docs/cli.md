# Command line

A cluster is a registered destination. A job is one allocation on that cluster.
The SSH host in `~/.ssh/config` is only how the cluster is reached.

```sh
molq cluster list
molq job list hpc
```

On a terminal, those two lists print a table. A pipe, a redirect, or `--json`
prints one JSON object with either `result` or `error`. The job table ends with
the machines or clusters that did not answer, if any; their jobs are missing from it. `--help` is text.
`--version` is JSON. Other commands print JSON; on a terminal, an error is text with
its `outcome` and its details. Watch streams one JSON response
per line. Diagnostics go to stderr. Exit codes are below.

## Connections

Without an endpoint, commands use a temporary stdio service. Select an HTTP
service with `--endpoint` and `--token`, or the configuration's `client` section.

```sh
molq --config ./config.json cluster list
molq --registry ./registry.db cluster list
```

The same connection applies to diagnostics, generic RPC, and `watch`. A file that you
name with `--config` must exist. An option takes its value as `--name VALUE` or
`--name=VALUE`, and the value is not empty.

## Jobs

```sh
molq job submit local --project-root "$PWD" -- echo hello
molq job submit hpc --project-root /shared/project --spec @job.json
molq transfer -a --exclude build/ ./inputs/ hpc:/shared/project/inputs/
molq job status --ref @ref.json
molq job wait --ref @ref.json --timeout 600 --interval 2
molq job logs --ref @ref.json --stream stderr --offset 0 --limit 65536
molq job cancel --ref @ref.json
```

`transfer` is rsync syntax: options, then `SRC... DEST`. `CLUSTER:PATH` names a
registered cluster the way rsync's `HOST:PATH` names a host; a plain path is
local. See [Files and logs](remote-files.md#transfer-files).

Use either `--spec` or argv after `--`. In argv mode, use `--name`, `--comment`,
`--partition`, and `--account` for scheduling. Use `--nodes`, `--tasks`,
`--cpus-per-task`, `--memory-bytes` (decimal bytes per node), and
`--time-limit-seconds` for resources. With a spec, include these in the
`scheduling` and `resources` objects. `--gpu-watchdog JSON` adds a
[GPU watchdog](nvidia-mps.md#gpu-watchdog) in argv mode; with a spec, set
`execution.watchdog.gpu`. `--spec @-` reads JSON from stdin.
Slurm and LSF support comments. Each scheduler validates the representation.

`job preview` takes the same project and specification or argv and returns
the rendered script without submitting. In the commands below, set
`CLUSTER`, `PROJECT`, `PARTITION`, `ACCOUNT`, and `SIF` explicitly. `PROJECT`
and `SIF` are absolute paths on Arrhenius, visible from the compute node.

```sh
molq job preview "$CLUSTER" --project-root "$PROJECT" \
  --partition "$PARTITION" --account "$ACCOUNT" \
  --tasks 1 --cpus-per-task 1 --time-limit-seconds 120 -- \
  apptainer exec --bind "$PROJECT:/work" --pwd /work -- "$SIF" /bin/sh inputs/run.sh
```

Add `--preset NAME`, repeatable, to apply saved presets; a project binding
for the project root applies by itself. The preview's `applied` object names
both. See [preferences](configuration.md#preferences).

Use the same arguments with `job submit` when ready. Pass a
`--request-key KEY` to reconcile that exact submission if the response is lost.
See the [Arrhenius quick start](https://user.naiss.se/arrhenius_hpc/quickstart/)
for site-specific scheduling and container requirements.

`--ref` accepts a saved JobRef, not the complete submit response. The
[quickstart](getting-started.md#command-line) shows how to extract it.
Wait timeouts and intervals are in seconds.

## Images

```sh
molq image plan gpu-box --profile @profile.json
molq image build gpu-box --profile @profile.json
molq image resolve gpu-box registry.site/me/task:3
```

These run the [image program](programs.md#image) of the cluster on this computer.
`job submit --image REFERENCE` runs an argv command in
[an image of its own](jobs.md#an-image-of-its-own).

## Queue and history

```sh
molq job list hpc --state running --name simulation
molq job history hpc --state failed --limit 100
molq job history hpc --refs @refs.json
molq job list hpc --limit 200
molq job observe hpc
molq job queue-wait hpc --since 2026-12-01T00:00:00Z
molq watch --cluster hpc --interval 5
molq job requeue --ref @ref.json
```

`--state` is repeatable. `job list` reads every page. With `--limit N` (1–1024) it
returns one, which can be shorter when the answer would be too large; pass its
`next_after` as `--after TOKEN` for the next one. `job observe --changes-only` leaves
out the snapshots. Range history accepts `--since` and `--until` as
RFC3339 timestamps and filters completion time in `[since, until)`; the default
window is 24 hours. `--refs` takes a JSON array and excludes range filters.
See [monitoring](monitoring.md) for coverage and cursor semantics.
For Shell, pass `--project-root PATH` to `job list`, `job observe`, and
`watch`.

`job queue-wait CLUSTER [--since TIME] [--until TIME]` summarizes how long your
jobs waited, grouped by native partition, account and QoS. It reports
evidence and changes nothing. See [queue waits](configuration.md#queue-waits).

## Preferences

```sh
molq preset set lammps-gpu --value @lammps-gpu.json
molq preset list
molq preset remove lammps-gpu
molq project set hpc /home/me/proj --account chem-2026 --note "grant 42"
molq project list hpc
molq project remove hpc /home/me/proj
```

`project set` takes `--account`, `--partition` and `--qos` shortcuts or a full
`--defaults JSON`. See [preferences](configuration.md#preferences) for the
precedence order.

## Destinations and diagnostics

```sh
molq cluster register --definition @hpc.json
molq cluster get hpc
molq cluster update hpc --definition @hpc.json --revision 1
molq cluster close gpu-box
molq cluster close gpu-box --force
molq ping
molq health
molq doctor
molq discover
```

`cluster close` closes the [machine](schedulers.md#open-and-close-the-machine) of
a cluster with a lifecycle and refuses while it has unfinished jobs. `--force`
closes it in any case, also when it does not answer: jobs running there end as
`node_failure`, and waiting jobs stay and open a new machine. It closes the machines
of single jobs too.

`ping`, `health`, and `doctor` do not submit work. `doctor` checks the same
configuration and connection as the other commands. `rpc METHOD --params` accepts
inline JSON, `@file`, or `@-` for stdin.

## Output contract

`molq --version` returns the product version in `result.version`.
`molq --help` and `molq COMMAND --help` print text. Arguments after `--` belong
to your executable, including `--help`.

`molq cluster list` and `molq job list` print a table when stdout is a terminal.
Pass `--json`, or redirect stdout, to receive the JSON object instead. Agents
use that object. They do not parse the table.

SDK methods return values and produce no console output. Python examples use
`json.dumps(...)`; TypeScript examples use `JSON.stringify(...)`. Logs remain
inside a JSON `text` field with offsets for bounded reads.

## Exit codes

| Exit | Meaning | Error kinds |
|---|---|---|
| 0 | Successful operation | |
| 1 | Unexpected internal failure, or a kind of a site's own program | `INTERNAL_ERROR` |
| 2 | Invalid input or unknown method | `INVALID_INPUT`, `METHOD_NOT_FOUND` |
| 3 | Missing destination, file, or cache | `CLUSTER_NOT_FOUND`, `CACHE_MISS`, `FILE_UNAVAILABLE` |
| 4 | Service, scheduler, transport or image service unavailable | `RUNTIME_UNAVAILABLE`, `SCHEDULER_UNAVAILABLE`, `TRANSPORT_UNAVAILABLE`, `CONNECTION_TIMEOUT`, `IMAGE_BACKEND_UNAVAILABLE` |
| 5 | Unsupported representation or channel | `SCHEDULER_UNSUPPORTED`, `TRANSFER_UNSUPPORTED`, `RESOURCE_REQUEST_INVALID`, `EXECUTION_RESOURCE_CONFLICT`, `RPC_CHANNEL_UNSUPPORTED`, `STATE_SCHEMA_INCOMPATIBLE`, `IMAGE_REFERENCE_INVALID`, `IMAGE_RESOLVE_UNSUPPORTED` |
| 6 | Wait or operation deadline | `WAIT_TIMEOUT`, `IMAGE_BUILD_TIMEOUT` |
| 7 | Authentication, permission, or rejection | `AUTH_REQUIRED`, `PERMISSION_DENIED`, `SUBMISSION_REJECTED`, `CANCEL_REJECTED`, `REQUEUE_REJECTED`, `IMAGE_BUILD_REJECTED` |
| 8 | Partial failure: some jobs or machines did not answer | `PARTIAL_FAILURE` |
| 9 | Confirmed failure of a job (`job status`, `job wait`) or an image build | `IMAGE_BUILD_FAILED` |
| 10 | Conflict, uncertain mutation, or identity mismatch | `CONFLICT`, `STATE_BUSY`, `OUTCOME_UNKNOWN`, `REGISTRY_MISMATCH`, `JOB_IDENTITY_MISMATCH`, `JOB_IDENTITY_UNVERIFIABLE`, `IMAGE_BASE_CHANGED`, `IMAGE_DIGEST_UNVERIFIED`, `IMAGE_TARGET_CHANGED` |

`molq discover` has the same list under `errors`, and the schema of every answer
under `results`. An unknown option, a missing value or an unreadable number is
`INVALID_INPUT`; molq does not ignore it. `job history` exits with 0 when it lists
failed jobs.

Cancellation acceptance does not confirm task completion. Check the JSON outcome
and later status. An unknown mutation outcome needs reconciliation before resend.
