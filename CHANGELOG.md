# Changelog

## Unreleased

A Shell `capacity` with GPUs has two lines. Jobs that want GPUs wait apart from the
others, so one that waits for a GPU no longer holds up the jobs behind it that need
none. It keeps its claim to CPUs and memory: who came later starts on the rest.

Budgets. The settings `gpu_budget` and `cpu_budget` limit the GPUs and CPUs of
all unfinished jobs together, over every cluster. Jobs without room wait as
`queued` and start by `scheduling.priority`, then in order, when earlier ones end; with `gpu_budget` 1, GPU
jobs run one after another. The service asks about counted jobs by itself.

One meaning of `scheduling.priority`: higher goes first. It orders the jobs that
wait in molq and those that wait for a Shell `capacity`, and a batch scheduler
gets it as its native priority, whose range the site limits.

Machines that molq opens and closes. A Shell cluster can have a `lifecycle`
instead of a `transport`: a program with three calls, `open`, `status` and
`close` (`molq.lifecycle` in Python). molq opens the machine for the first job,
runs every job on it over SSH, and closes it after `idle_seconds` without one.
`cluster list` shows its state and `cluster close` closes it. With `--force`
(`close_machine(force=True)`, `closeMachine({force: true})`, `clusters.close` with
`force`) it closes even with unfinished jobs or when it does not answer: jobs
running there end as `node_failure`, and waiting jobs open a new machine.

Programs of the site. `transport`, `scheduler` and `image` of a cluster can be
`{command, config}` like `lifecycle`: a transport is used like `ssh`, a scheduler
overrides five methods (`molq.scheduler`), an image builder three (`molq.image`).
`molq image plan|build|resolve CLUSTER` runs the last one and replaces
`molq-image`, the entry points `molq.image_preparers`, `LAVAS_CLUSTER_FILE` and
the Python functions `prepare_image`, `plan_image` and `resolve_image`.

Images of single jobs. `execution.container` has `image` and `mounts` and works on
every cluster with a `lifecycle`. The job gets a machine of its own; molq copies
the mounts there and the results back to the same path. `lifecycle` programs get
the image as a third argument of `open`. Cancelling such a job when its machine
does not answer ends the job and closes the machine.

Submissions with an unknown outcome stay in the queue while molq searches for
them. They fail only when the scheduler answers, after 15 minutes, that it has no
such job; a target out of reach no longer makes a job `failed` that may well run.
Cancelling one after 15 minutes gives up on it and frees its place.

Partial answers. `jobs.list` and `jobs.observe` return the jobs of the machines
that answered and name the others in `coverage.errors`; the job table of the CLI
prints them below the jobs. On clusters with a lifecycle or a scheduler program,
range history covers the 3 days that molq keeps: `query.source` is `registry`, and
an older `since` is reported in `coverage.errors`.

One database, tidied up. The registry has five tables, `settings`, `clusters`,
`machines`, `jobs` and `job_output`, and molq writes nothing else on its host.
Settings, presets and project defaults moved there from the configuration file,
which now holds only `serve` and `client`; set them with `config.set`,
`presets.set` and `projects.set`. When a job has ended, serve stores its end and
its output and deletes its own files from the project; both go after three
days, and the database file shrinks with them. A job that its scheduler reports as
running after all is followed again instead of losing its files, and the record of
a job that a waiting job depends on stays. Older molq versions cannot open the upgraded registry. Removed:
`config.reload`, `maintenance.*` and the import of 0.8 submission files.

Lavas opens one devbox per cluster this way (`python -m molq.lavas.devbox`)
instead of a sandbox per job. Removed with that: external Schedulers
(`scheduler: "external"`, `molq.scheduler_plugin`, `molq-scheduler-lavas`),
`transport: none`, `jobs.connect` with `job ssh`, the
Lavas input packs and the separate CPU ledger. Remove such clusters before you
upgrade. A refused API key fails at once instead of being tried again. The check
that base images are pinned covers indented `FROM` lines and `COPY --from`. While
an image is built, a refusal is reported instead of being taken for a slow answer.
An empty list, which Lavas answers without the list but with other fields, is read as
empty: clusters without a devbox could be neither opened nor closed, and no image
could be built.

Jobs that wait, restart or end. A waiting job also stays queued when the login to
its cluster has expired, and jobs of an unreachable cluster no longer hold back
those of other clusters. A requeued Slurm job is still followed: molq counts it in
the budget and saves its output. molq gives up saving an output only after 24
hours of really trying, or one hour on a machine it opened; time without a running
serve does not count. If a run directory is missing then, the job says so in
`native_diagnostic.error`. When a lifecycle says why a machine ended, its jobs have
the reason in `native_diagnostic.error.context.reason`.

Schedulers. One forgotten or unreadable job no longer hides the others, and long
queues are listed. Shell jobs are recognised in every time zone, and a job on another
login node is no longer taken for dead; cancel it through that node. PBS and LSF
report cancelled, timed-out and out-of-memory jobs, and their logs grow during the
run. PBS works without a job history for jobs that still run, and gives several nodes
different hosts. An error of `sbatch`, `qsub` or `bsub` that leaves the submission
open is `OUTCOME_UNKNOWN`, and molq looks for the job. `priority` 0 no longer holds
Slurm jobs, and `SBATCH_*` variables no longer override a request. A Shell `capacity`
refuses several units or MPI ranks without `tasks`, like the other schedulers.
Cancelling a Shell job kills after ten seconds what ignores TERM. SSH works for macOS
accounts with long user IDs.

Machines of single jobs are listed in `machine.jobs` of a cluster, and
`cluster close --force` closes them too.

The registry and its `-wal` and `-shm` files are created with mode 0600. Two first
starts at the same time no longer fail, and a running serve sees at its next call
that another process changed a cluster. Whole numbers above 2^53 in the config of a
site program arrive there unchanged.

The contract describes answers too: `results` has a schema for every method, from
which the Python and TypeScript types are generated, and `errors` lists every
error kind with the exit code of the CLI. `CONNECTION_TIMEOUT` and
`IMAGE_BACKEND_UNAVAILABLE` now exit with 4, and the other `IMAGE_*` kinds with the
code of their class instead of 1. `failure_reason` has one set of values for all
schedulers, also for a scheduler program; Shell reports `timeout` instead of
`timed_out`.

The CLI refuses what it does not understand. An option that a command does not
have, a missing value, a number it cannot read and a stray word are
`INVALID_INPUT` (exit 2); they were ignored before, or replaced by the default.
`cluster list` shows a program of the site as `program`, without its config.

Answers of programs are read strictly: anything before or after the one answer of
a lifecycle or image program makes it invalid. molq asks a lifecycle program again
then, and keeps the outcome of an error that the program reports. A malformed
answer of an image program is `IMAGE_BACKEND_UNAVAILABLE`;
`IMAGE_REFERENCE_INVALID` is left for an image that is not named by its digest.

Configuration. A file that you name must exist, for the CLI, `serve`, `watch`,
`doctor`, Python and TypeScript, and an unknown field is refused. Every client starts
`client.executable` of the file in use, also of the default one, unless an argument
says otherwise; Python and TypeScript refuse a YAML file with that field, and a file
that is not JSON. An empty `--config`, `--registry` or other option value is
`INVALID_INPUT`, and `--option=value` works.

Connections. A failed connection says why in `context.detail`. One bad answer no
longer closes an HTTP client, and `watch` opens a new session when its own has ended.
A call that has its own time limit may take 15 seconds longer than that, whatever the
limit of the connection. Ctrl-C in a client no longer kills the service it started
while that works on a change. No client uses a proxy for this computer; Python now
follows the environment for other hosts. In TypeScript, requests wait in the client
instead of the pipe, so their time limit starts when they are sent and those behind a
failed one are `not_applied`; the token is no longer a public field.

`molq serve` finishes running calls when it is told to stop, up to 30 seconds, and
drops clients that do not send their request header.

Pages and changes. `jobs.list` takes `limit` and `after` and answers with
`next_after` (`job list --limit --after`), and `jobs.observe` takes `changes_only`
(`--changes-only`, `changesOnly`), which leaves out the snapshots. `watch` uses it, and
prints `watch.resync` when changes may have been missed and `watch.coverage` when a
part of a cluster stops or starts answering. `files.touch` takes a `mode`. The
freshness value `stale` and the source `last_known`, which nothing reported, are gone.

Requests. A `Path` works in every path field of a Python request and must belong to
the cluster of the job. A string in place of an argv list is refused in Python and
TypeScript; it became one argument per letter. `Molq.rpc` sends `None` as `null`.
A transfer between destinations of different registries is `REGISTRY_MISMATCH`. In
TypeScript, `transfer` accepts the destinations that `submit` returns. `MolqError` can
be pickled. `list_page` and `read_many` work on local paths. Python and TypeScript
methods are typed with their results. Removed: the module `molq.cli`; `python -m molq`
and `molq` stay.

Remote files and observations. A lost connection no longer truncates a remote file.
Renaming onto a link to a directory replaces the link. A missing job no longer hides
the changes of others, and an observation whose answer got lost can be asked for again
with its old cursor. Long file lists no longer stop a copy, and csh and tcsh login
shells work. With a scoped root, rsync options that name other files are refused.

Lavas. All pages of a list are read, and an incomplete one is never taken for "closed"
or "no such build". Of two devboxes with one label the oldest is the machine, and the
other is deleted. A build that molq cancelled at its timeout can be repeated, as can a
creation that was never sent. Unpinned `syntax` frontends, bind mounts without `from=`
and local sources in the JSON form of `COPY` and `ADD` are refused. A second call for
the same image waits, then fails with `STATE_BUSY`.

`CondaEnvironment` no longer passes `--`, which conda ran as the command. Programs
answer molq also when an error holds a value that JSON cannot represent.

An unexpected failure of the CLI is `INTERNAL_ERROR` with exit 1, and `job history` no
longer exits with 9 when it lists a failed job. On a terminal an error shows its
outcome and all its details.

The source distribution builds again: it had no `lifecycle` package. The wheels are now
built from it.

TypeScript: `submit` accepts `capacity`, `lifecycle` and `image`; `transfer` takes
`{timeoutSeconds}` before the rsync options; `logs` is typed with `bytes_read`.

Shell capacity. A Shell cluster can declare `capacity` (`cpus`, optional
`memory_bytes`). Its jobs then accept CPU, memory and time requests, wait their
turn, get CPUs of their own, and report `queued`, `timed_out` and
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
receipts live under `<project_root>/.molq/jobs/<run_id>` while the job runs. PBS
and Shell use temporary batch scripts, and Slurm and LSF stream them on stdin.

`files.transfer` is the only file copy, in rsync syntax: `molq transfer [OPTION...] SRC... DEST` with `CLUSTER:PATH` operands. Options pass to rsync unchanged and nothing is implied, so `-a`/`--delete` are written by the caller; transport-owned options (`-e`, `--rsync-path`, `-M`, daemon) are rejected. The wire takes `sources`, `destination` and `options`; the result carries rsync's `output`.

`mq.Path("CLUSTER:/path")` is a `PurePosixPath` that keeps its cluster through path arithmetic and pickling, with the `molab.Path` I/O methods plus `is_symlink`, `glob`, `rglob`, `touch`, `rmdir`, `rename`, `replace` and `transfer`. Cluster I/O uses the new single-path `files.stat`, `list`, `read`, `write`, `mkdir`, `remove`, `rename` and `touch` RPCs.

`files.mkdir` masks the requested mode (default `0o777`) by the target's umask, as `pathlib.Path.mkdir` does; it used to set the mode verbatim, so every directory it created was world-writable.

## 0.9.0

Breaking architecture replacement: one serve process and one RPC contract. CLI, Python sync/async SDK and the TypeScript SDK are peer clients. There is no web UI and no compatibility layer for an older API.

Python restores the `submit(...)` → `@destination` → `yield JobSpec` style. Each yield receives a Job, and the function's return is preserved. Async Python uses `asubmit(...)`. TypeScript uses `await submit(...)` and destination-wrapped generator functions, with typed arguments and results; Node starts temporary stdio without an HTTP factory. Submission, validation and preview require JobSpec values; ordinary decorated functions return normally without submitting.

Scheduler/Transport are orthogonal async modules; OpenSSH owns connection configuration and multiplexing. Native scheduler/accounting and original Shell receipts supply task truth. SQLite persists only registry metadata and Clusters; settings and presets live in JSON or YAML. Detached Shell jobs survive client/Runtime exit.

Allocations use separate Resources/Scheduling/Execution, explicit bounded Unit/Sequence/Parallel plans, CPU/task budgets, site-bound MPI and formal nvidia_mps requests. Unsupported mappings fail explicitly. Agent-first JSON output, structured errors and exit codes, and stdio, HTTP and WebSocket entry points replace the old CLI, dashboard and daemon.

Removed Submitor, mirrored job state/history, retry, retention, workspace, plugin host and implicit local destination fallback. Re-register destinations and save registry-qualified native JobRefs. HPC mappings are fixture-tested; local execution is POSIX/Bash, with Windows control-plane checks in CI.

All SDK durations use seconds. SDKs are silent; CLI/help/version/diagnostics use JSON-RPC envelopes and watch uses NDJSON. Examples serialize results as JSON. Invalid request controls fail before dispatch; disconnected mutations retain unknown outcomes without resend.

Before 1.0 there is no independent protocol version or backward compatibility. The canonical schema is protocol/contract.json; hello reports the product release, registry identity, methods and limits without protocol/schema version fields.
