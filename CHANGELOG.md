# Changelog

## Unreleased

Budgets. The settings `gpu_budget` and `cpu_budget` limit the GPUs and CPUs of
all unfinished jobs together, over every cluster. Jobs without room wait as
`queued` and start by `scheduling.priority`, then in order, when earlier ones end; with `gpu_budget` 1, GPU
jobs run one after another. The service asks about counted jobs by itself.

Machines that molq opens and closes. A Shell cluster can have a `lifecycle`
instead of a `transport`: a program with three calls, `open`, `status` and
`close` (`molq.lifecycle` in Python). molq opens the machine for the first job,
runs every job on it over SSH, and closes it after `idle_seconds` without one.
`cluster list` shows its state and `cluster close` closes it.

Programs of the site. `transport`, `scheduler` and `image` of a cluster can be
`{command, config}` like `lifecycle`: a transport is used like `ssh`, a scheduler
overrides five methods (`molq.scheduler`), an image builder three (`molq.image`).
`molq image plan|build|resolve CLUSTER` runs the last one and replaces
`molq-image`, the entry points `molq.image_preparers`, `LAVAS_CLUSTER_FILE` and
the Python functions `prepare_image`, `plan_image` and `resolve_image`.

Images of single jobs. `execution.container` has `image` and `mounts` and works on
every cluster with a `lifecycle`. The job gets a machine of its own; molq copies
the mounts there and the results back to the same path. `lifecycle` programs get
the image as a third argument of `open`.

One database, tidied up. The registry has five tables, `settings`, `clusters`,
`machines`, `jobs` and `job_output`, and molq writes nothing else on its host.
Settings, presets and project defaults moved there from the configuration file,
which now holds only `serve` and `client`; set them with `config.set`,
`presets.set` and `projects.set`. When a job has ended, serve stores its end and
its output and deletes its own files from the project; both go after three
days, and the database file shrinks with them. Older molq versions cannot open the upgraded registry. Removed:
`config.reload`, `maintenance.*` and the import of 0.8 submission files.

Lavas opens one devbox per cluster this way (`python -m molq.lavas.devbox`)
instead of a sandbox per job. Removed with that: external Schedulers
(`scheduler: "external"`, `molq.scheduler_plugin`, `molq-scheduler-lavas`),
`transport: none`, `jobs.connect` with `job ssh`, the
Lavas input packs and the separate CPU ledger. Remove such clusters before you
upgrade.

Shell capacity. A Shell cluster can declare `capacity` (`cpus`, optional
`memory_bytes`). Its jobs then accept CPU, memory and time requests, wait in
submission order, get CPUs of their own, and report `queued`, `timed_out` and
their submit, start and end times. With `"bind": false` the CPUs are only
counted and every job may use the whole machine. With `gpus`, jobs may ask for
GPUs and see only their own. No daemon runs on the target. Listing live
Shell jobs reads the process list once instead of once per job.
Shell commands run with the account's umask, not the private one of the
receipts.

GPU watchdog. `execution.watchdog.gpu` (`Watchdog(GPUWatchdog(...))` in
Python, `--gpu-watchdog JSON` in argv mode) samples GPU utilization inside the
batch script beside the plan. Samples and a JSON verdict go to the run
directory and are read with `logs.read` streams `gpu` and `watchdog`. With
`action: terminate` a job judged idle is stopped; sampling failures leave the
job running. Validation rejects multi-node watchdogs (Slurm needs an explicit
`nodes: 1`), and `terminate` without a `gpu` accelerator or with
`nvidia_mps`.

Usage preferences. Presets gain an optional `note` and `cluster` and can be
applied at submit time: `job submit|preview --preset NAME` (repeatable), and
`presets=` / `presets` in Python and TypeScript. Project bindings
(`molq project set CLUSTER PATH --account A`, `projects.*` RPC,
`cluster.projects`) give a destination's defaults to submissions under a
target project directory. A submission layers cluster defaults, the project
binding, presets in order, then the request; preview reports the merged spec
and an `applied` object. `molq preset list|get|set|remove` replaces raw
`presets.*` RPC calls. `job queue-wait` (`jobs.queue_wait`) groups the target
user's jobs by native partition, account and QoS and reports wait statistics,
pending jobs and the scheduler's start forecast. It is evidence only; molq
does not choose a partition or account itself.

Job snapshots carry native `partition`, `account`, `qos` and
`estimated_start_at`. A pending Slurm job's start forecast is no longer
reported as `started_at`.

The contract lists the methods that may change state, and every client reads
that list instead of keeping its own copy. `files.chmod` and `files.symlink`
were missing from those copies, so a lost response reported `not_applied`
when the change may have happened; they now report an unknown outcome.
Saving settings or presets no longer adds empty `client` and `serve` sections
to the configuration file.

Image preparers: `molq.image` (`plan_image`, `prepare_image`, `resolve_image`)
and `molq-image` run an installed preparer on the client; molq ships `lavas`.

Wheels are tagged `py3-none-<platform>` and published for Linux (glibc and
musl), macOS 12+, and Windows on x86_64 and arm64, so any Python 3.12+ installs
the compiled service without Go.

The CLI names the object. Destinations are `molq cluster list|get|register|update|close|remove`. Allocations are `molq job list|submit|preview|status|cancel|requeue|logs|wait|history|observe`. `molq list`, `molq clusters`, and the old top-level job verbs are rejected with the replacement usage. On a terminal, the two list commands print a table; a pipe, a redirect, or `--json` keeps the JSON object. `--help` is text.

CLI argv submissions accept partition, account, and CPU resource flags.
`job preview` renders the same job specification without submitting.
`transfer --transfer-deadline` sets the total copy limit. In Python,
`JobSpec.argv` and `ExecutionUnit.argv` accept a prepared Environment, and
`Workspace.upload` and `Workspace.download` copy inputs and named outputs
using the existing transfer path. The Arrhenius CPU harness exercises these
operations with an explicitly selected SSH alias, project, account, partition,
and SIF.

SSH uses the alias's OpenSSH ControlPath when one is configured, so an existing ControlMaster is the connection. A private ControlPath remains the fallback. `AUTH_REQUIRED`, `TRANSPORT_UNAVAILABLE`, and `CONNECTION_TIMEOUT` from that connection stay those kinds, with the SSH diagnostic, instead of being rewritten as `SCHEDULER_UNAVAILABLE`.

Slurm maps `after_started` to the native `after` dependency, which waits until the named allocation has begun.

Slurm receives the batch script through `sbatch` stdin. The command line pins the default working directory and allocation logs to the MolQ job directory, taking precedence over inherited `SBATCH_*` settings.

Submissions now require an explicit target project root. Default logs and Shell
receipts live under `<project_root>/.molq/jobs/<run_id>`. Terminal observation
leaves them on the target for explicit reads and transfers. PBS and Shell
use temporary batch scripts, and Slurm and LSF stream them on stdin.

The registry now holds durable keyed submission evidence in SQLite. On upgrade,
legacy submission keys remain reserved. Explicit maintenance checks old
archives for complete duplicates before deleting local copies.

`files.transfer` is the only file copy, in rsync syntax: `molq transfer [OPTION...] SRC... DEST` with `CLUSTER:PATH` operands. Options pass to rsync unchanged and nothing is implied, so `-a`/`--delete` are written by the caller; transport-owned options (`-e`, `--rsync-path`, `-M`, daemon) are rejected. The wire takes `sources`, `destination` and `options`; the result carries rsync's `output`.

`mq.Path("CLUSTER:/path")` is a `PurePosixPath` that keeps its cluster through path arithmetic and pickling, with the `molab.Path` I/O methods plus `is_symlink`, `glob`, `rglob`, `touch`, `rmdir`, `rename`, `replace` and `transfer`. Cluster I/O uses the new single-path `files.stat`, `list`, `read`, `write`, `mkdir`, `remove`, `rename` and `touch` RPCs. Protocol major is 2.

`files.mkdir` masks the requested mode (default `0o777`) by the target's umask, as `pathlib.Path.mkdir` does; it used to set the mode verbatim, so every directory it created was world-writable.

## 0.9.0

Breaking architecture replacement: one serve process and one RPC contract. CLI, Python sync/async SDK and the TypeScript SDK are peer clients. There is no web UI and no compatibility layer for an older API.

Python restores the `submit(...)` → `@destination` → `yield JobSpec` style. Each yield receives a Job, and the function's return is preserved. Async Python uses `asubmit(...)`. TypeScript uses `await submit(...)` and destination-wrapped generator functions, with typed arguments and results; Node starts temporary stdio without an HTTP factory. Submission, validation and preview require JobSpec values; ordinary decorated functions return normally without submitting.

Scheduler/Transport are orthogonal async modules; OpenSSH owns connection configuration and multiplexing. Native scheduler/accounting and original Shell receipts supply task truth. SQLite persists only registry metadata and Clusters; settings and presets live in JSON or YAML. Detached Shell jobs survive client/Runtime exit.

Allocations use separate Resources/Scheduling/Execution, explicit bounded Unit/Sequence/Parallel plans, CPU/task budgets, site-bound MPI and formal nvidia_mps requests. Unsupported mappings fail explicitly. Agent-first JSON output, structured errors and exit codes, and stdio, HTTP and WebSocket entry points replace the old CLI, dashboard and daemon.

Removed Submitor, mirrored job state/history, retry, retention, workspace, plugin host and implicit local destination fallback. Re-register destinations and save registry-qualified native JobRefs. HPC mappings are fixture-tested; local execution is POSIX/Bash, with Windows control-plane checks in CI.

All SDK durations use seconds. SDKs are silent; CLI/help/version/diagnostics use JSON-RPC envelopes and watch uses NDJSON. Examples serialize results as JSON. Invalid request controls fail before dispatch; disconnected mutations retain unknown outcomes without resend.

Before 1.0 there is no independent protocol version or backward compatibility. The canonical schema is protocol/contract.json; hello reports the product release, registry identity, methods and limits without protocol/schema version fields.
