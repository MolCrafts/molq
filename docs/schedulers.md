# Clusters

Bind a destination once, then select it with `submit("name")` or the CLI.

## Local execution

```python
from molq import submit

local = submit("local", "local", project_root=Path.cwd())
local.close()
```

Shell launches detached Bash jobs. Use it for local commands; formal allocation
resources such as memory, CPU counts, or queue accounts require a batch scheduler.

## Slurm over SSH

Set up an SSH alias in `~/.ssh/config` and confirm that you can connect without
an interactive prompt. molq uses system OpenSSH in BatchMode; your SSH config
owns authentication, jump hosts, and multiplexing. If that alias already sets
`ControlPath`, molq uses the master you opened and does not start a second one.
A terminal login is shared only while that master is running (`ssh -O check ALIAS`).

```python
from molq import submit

hpc = submit(
    "hpc",
    "slurm",
    transport={"kind": "ssh", "alias": "research"},
    launcher="srun",
    defaults={
        "resources": {"tasks": 1, "cpus_per_task": 2},
        "scheduling": {"account": "your-project"},
    },
)
hpc.close()
```

Replace the alias and account with your site's values. Paths in execution
specs refer to the target filesystem. Sync inputs with `transfer`, then
submit. molq copies the batch script to a temporary file on the target, checks
that it is complete, and submits it. `SBATCH_*` variables of the account do not
change the request: only `SBATCH_EXPORT`, `SBATCH_WCKEY`, and the partition,
account, QoS or reservation that the request leaves open are used. The default
logs live in `<project_root>/.molq/jobs/<run_id>/` on the target. An explicit execution or unit
`cwd` controls where the payload runs. Use target scratch visible to the
compute nodes for temporary payload files.

For the CLI, save the equivalent definition as JSON:

```sh
molq cluster register --definition @hpc.json
molq cluster list
molq cluster get hpc
```

## Scheduler mappings

| Scheduler | Supported representation | Limits in 0.9.0 |
|---|---|---|
| `shell` | Detached commands and target receipts; with a `capacity`, CPUs, memory, time and a queue | One node; no partitions, dependencies or arrays; GPUs only with a `capacity` that has some |
| `slurm` | Nodes, tasks, CPU budgets, memory, time, GPUs, MPS, dependencies, native steps | One accelerator request |
| `pbs` | OpenPBS JSON/select dialect, even task layout, per-node memory/GPU, time, dependencies | Set `pbs_dialect="openpbs"`; no QoS, reservation, exclusive, model, or MPS mapping. Several nodes are different hosts; jobs are not rerunnable. The server needs `job_history_enable=True`, or PBS forgets a job when it ends |
| `lsf` | Single node, one CPU per task, time, common scheduling and dependencies | Other layouts, memory, GPU, and MPS requests are rejected; jobs are not rerunnable |

Set `launcher` explicitly for MPI. Use `srun` for Slurm native steps, or a site
`mpirun` / `mpiexec` binding for supported MPI layouts.

`validate()` and `preview()` check whether a request can be represented exactly.
The native scheduler decides whether resources and permissions are available.
Several units, or more than one MPI rank, need explicit `tasks` on every scheduler.

## Share one machine without a batch system

A Shell destination runs every job at once. Give it a `capacity` and its jobs
share the machine instead:

```json
{"name": "testbox", "scheduler": "shell",
 "transport": {"kind": "ssh", "alias": "testbox"},
 "capacity": {"cpus": 720, "memory_bytes": "2000000000000"}}
```

- A job takes `tasks` × `cpus_per_task` CPUs (one by default) and
  `memory_bytes`. It is `queued` until both are free. The waiting job with the
  highest [priority](configuration.md#priority) goes first, then the oldest.
- It is bound to CPUs of its own, on one NUMA node when one has room, so `nproc`
  and OpenMP see the job's share and not the machine. With `"bind": false` the
  CPUs are only counted: every job may use the whole machine, so one that is
  waiting on something leaves no core idle. Choose it for builds and tests, not
  for timings.
- With `"gpus": 1` in the capacity, jobs may ask for GPUs. Each gets its own, named
  in `CUDA_VISIBLE_DEVICES`; a job that asked for none sees none. Jobs that want
  GPUs wait in a line of their own: one that waits for a GPU keeps its claim to CPUs
  and memory, and the jobs without GPUs behind it start on the rest.
- Memory is counted, not enforced. Without a capacity `memory_bytes` it is not
  counted either.
- After `time_limit_seconds` of running, the job gets `TERM`, ten seconds later
  what is left of it gets `KILL`, and its state is `timed_out`.
- `job list` without a project shows every unfinished job on the machine.

Nothing is installed and no service runs there: each job waits for its own turn,
with its place in line kept in `/tmp/molq-<uid>`. Only molq jobs of the same
user are counted. All destinations that name the same machine and user share one
line, each up to its own capacity. The target must be Linux with `flock`,
`taskset` and `lscpu` (util-linux). A site that already has a batch system should
use that one.

## Open and close the machine

Some machines exist only while you use them, such as a cloud instance. Give the
destination a `lifecycle` instead of a fixed address, and molq opens the machine
for the first job, runs all jobs on it, and closes it when it has been idle:

```json
{"name": "gpu-box", "scheduler": "shell",
 "capacity": {"cpus": 16, "memory_bytes": "128000000000", "gpus": 1},
 "lifecycle": {"command": ["/opt/venv/bin/my-machines"], "idle_seconds": 1800,
               "config": {"region": "west"}}}
```

- `capacity` is required: it is the size of the machine, and what its jobs share.
- The machine counts against the [budgets](configuration.md) with its whole
  capacity while it is open; its jobs do not count again. If another
  destination waits for that budget, an idle machine is closed at once.
- `idle_seconds` is 1800 by default.
- When the program reports the machine as open, molq logs in and checks that it
  has `bash`, `ps`, `flock`, `taskset` and `lscpu`. Jobs that wait for a machine
  without them fail with the names, and so do they if it cannot be reached
  within ten minutes.
- Jobs are `queued` until the machine is open. Files and logs on it can be read
  while it is open; keep results on shared storage or fetch them before.
- If the machine ends by itself, its running jobs fail with `node_failure`, and
  the next waiting job opens a new one. If the program gave a reason, it is in
  `native_diagnostic.error.context.reason` of these jobs.
- `cluster list` shows the machine as `closed`, `opening`, `open` or `closing`.
  `cluster close` closes it now, unless it has unfinished jobs. With `--force`
  (`cluster.close_machine(force=True)`, `cluster.closeMachine({force: true})`) it
  closes in any case, also when it does not answer: jobs running there end as
  `node_failure`, and waiting jobs stay and open a new machine. A definition can
  only be changed or removed while the machine is closed.
- A job with [its own image](jobs.md#an-image-of-its-own) has its own machine. The
  open ones are in `machine.jobs`, each with `job` (the native ID in the JobRef),
  `state`, and perhaps `since` and `error`. `cluster close` leaves them alone;
  with `--force` it closes them too.
- Only a running `molq serve` opens and closes machines. If it stops, an open
  machine stays open until it runs again.

`command` is a program that molq runs as `<command> open`, `status` or `close`,
without a shell. It reads `{"id", "config"}` from stdin, with `capacity` and
perhaps `image` for `open`, and prints one answer. In Python, override three methods:

```python
from molq.lifecycle import Lifecycle, closed, main, opened, opening


class MyMachines(Lifecycle):
    def open(self, id, capacity, image):  # ask for the machine; do not wait for it
        ...

    def status(self, id):  # opening(), opened({"host": ...}) or closed("why")
        ...

    def close(self, id):
        ...


if __name__ == "__main__":
    main(MyMachines)
```

`id` names the machine, so use it to find it again. The machine of the cluster
keeps its ID for good; a job with [an image of its own](jobs.md#an-image-of-its-own)
gets another one, and `image` is then what the job named, otherwise `None`.
Each call may be repeated and has 90 seconds. The program decides nothing about
jobs, budgets or files. `opened` takes `host` and optionally `user`, `port`,
`proxy_jump` and `identity_file`; ssh must reach it without a question. If ssh
cannot, name a [transport program](programs.md#transport) beside the lifecycle:
it gets whatever `opened` was given.
[Lavas](lavas.md) devboxes work this way.

## Update a destination

Read the definition and its `revision`, then pass a complete replacement to
`cluster.update(definition, expected_revision=revision)`. CLI equivalents use
`--definition` and `--revision`.

Rename preserves the cluster ID. Changing its scheduler or transport requires a
new cluster, except for the path of a [program](programs.md). A cluster whose
machine is not closed cannot be changed, only its `lifecycle` while that fails.
Removing a definition leaves native jobs running; keep the definition if you
need to query those jobs later.
