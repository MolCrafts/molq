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
submit. MolQ streams the batch script to `sbatch` and passes the default working
directory and allocation log paths as command-line options. They live in
`<project_root>/.molq/jobs/<run_id>/` on the target. An explicit execution or unit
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
| `shell` | Detached commands and target receipts; with a `capacity`, CPUs, memory, time and a queue | One node; no GPUs, partitions, dependencies or arrays |
| `slurm` | Nodes, tasks, CPU budgets, memory, time, GPUs, MPS, dependencies, native steps | One accelerator request |
| `pbs` | OpenPBS JSON/select dialect, even task layout, per-node memory/GPU, time, dependencies | Set `pbs_dialect="openpbs"`; no QoS, reservation, exclusive, model, or MPS mapping |
| `lsf` | Single node, one CPU per task, time, common scheduling and dependencies | Other layouts, memory, GPU, and MPS requests are rejected |
| `external` | Whatever the external Scheduler process maps; see [External schedulers](external-schedulers.md) | Defined by that process |

`execution.container` (a `repo@sha256:<digest>` image that is the whole job's
runtime, with optional `env`, `workdir` and `mounts` of
`{source, target, read_only}`) is rejected by `shell`, `slurm`, `pbs` and `lsf` with
`SCHEDULER_UNSUPPORTED`; wrap unit commands with an Apptainer environment there.

Set `launcher` explicitly for MPI. Use `srun` for Slurm native steps, or a site
`mpirun` / `mpiexec` binding for supported MPI layouts.

`validate()` and `preview()` check whether a request can be represented exactly.
The native scheduler decides whether resources and permissions are available.

## Share one machine without a batch system

A Shell destination runs every job at once. Give it a `capacity` and its jobs
share the machine instead:

```json
{"name": "testbox", "scheduler": "shell",
 "transport": {"kind": "ssh", "alias": "testbox"},
 "capacity": {"cpus": 720, "memory_bytes": "2000000000000"}}
```

- A job takes `tasks` × `cpus_per_task` CPUs (one by default) and
  `memory_bytes`. It is `queued` until both are free, in submission order.
- It is bound to CPUs of its own, on one NUMA node when one has room, so `nproc`
  and OpenMP see the job's share and not the machine. With `"bind": false` the
  CPUs are only counted: every job may use the whole machine, so one that is
  waiting on something leaves no core idle. Choose it for builds and tests, not
  for timings.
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

## Update a destination

Read the definition and its `revision`, then pass a complete replacement to
`cluster.update(definition, expected_revision=revision)`. CLI equivalents use
`--definition` and `--revision`.

Rename preserves the cluster ID. Changing its scheduler or transport requires a
new cluster. Removing a definition leaves native jobs running; keep the definition if
you need to query those jobs later.
