# Configuration

The default configuration is `~/.molcrafts/molq/config.json`. Select another JSON
or YAML file with `--config`. Configuration files are used individually, not merged.
The default file may be missing; a file that you name must exist, in every client. A
field that molq does not know is refused.

## Temporary service

With no endpoint, the CLI starts a temporary stdio service. Python does the same
with `Molq()`. Everything else molq keeps is in one database, the registry, by
default `~/.molcrafts/molq/registry.db`: settings, clusters, open machines, jobs
and the output of finished jobs. See [what is kept, and for how long](#what-is-kept-and-for-how-long).

Choose a separate registry for a project:

```python
import json

from molq import Molq

mq = Molq(registry="./registry.db")
print(json.dumps(mq.clusters.list(), ensure_ascii=False))
mq.close()
```

```sh
molq --registry ./registry.db cluster list
```

Keep the registry on local disk. Use one active service per registry when sharing
observations; independent instances do not share caches or cursors.

## Shared service

Save this as `config.json`. Replace the example token with your own token of at
least 16 characters; server and client tokens must match.

```json
{
  "serve": {
    "host": "127.0.0.1",
    "port": 17891,
    "token": "replace-with-your-own-token"
  },
  "client": {
    "endpoint": "http://127.0.0.1:17891",
    "token": "replace-with-your-own-token"
  }
}
```

Start the service in one terminal:

```sh
molq serve --config ./config.json
```

Use it from another:

```sh
molq --config ./config.json cluster list
```

Python and TypeScript take the endpoint and token explicitly:

```python
import json

mq = Molq(endpoint="http://127.0.0.1:17891", token="replace-with-your-own-token")
print(json.dumps(mq.clusters.list(), ensure_ascii=False))
mq.close()
```

For HTTP connections, the registry belongs to the service.
`Molq(config=...)` selects a temporary service's file; it does not select an HTTP
endpoint from the file's `client` section. The CLI does read that section.

`client.executable` names another `molq` binary for the temporary service. Every
client reads it from the configuration file in use, also from the default one. An
argument of the client goes first (`command` in TypeScript); without either, the CLI
starts itself, Python the binary of its package, and Node `molq` on PATH. Put it in a
JSON file: Python and TypeScript refuse a YAML file that has it.

A connection to this computer never uses a proxy. For other hosts, the CLI and Python
follow `HTTPS_PROXY`, `HTTP_PROXY` and `NO_PROXY`; Node does so when you set
`NODE_USE_ENV_PROXY=1`.

`molq serve` stops on Ctrl-C or SIGTERM: it takes no new connections and gives running
calls up to 30 seconds. A second signal stops it at once.

## Settings

```sh
molq rpc config.get --params '{"key":"cache_max_age"}'
molq rpc config.set --params '{"key":"cache_max_age","value":5}'
```

The settings are `default_cluster`, `cache_max_age`, `cache_max_entries`,
`gpu_budget` and `cpu_budget`. They are kept in the registry; a configuration
file with `settings`, `presets` or `projects` is refused. `default_cluster` is a
saved preference; RPC operations still require an explicit scope.

## Budgets

`gpu_budget` and `cpu_budget` limit what the unfinished jobs of this molq
installation use together, over all clusters. A job that does not fit is
accepted, waits, and is submitted when earlier jobs end, by
[priority](#priority) and then in the order of submission:

```sh
molq rpc config.set --params '{"key":"gpu_budget","value":1}'
```

With `gpu_budget` 1, GPU jobs run one after another, whichever cluster they are
for. Without a setting there is no limit; the value `null` removes one.

- A waiting job is `queued` with `raw_state` `MOLQ_WAITING`. Its `ref` stays the
  same after the scheduler has the job, and list, status, wait and cancel work
  on it. Its `native_diagnostic` shows the budgets, and an `error` if the last
  attempt to submit it failed because the cluster could not be reached or the
  login to it has expired (`AUTH_REQUIRED`). It stays queued until that is over.
- A job counts `accelerators` (one GPU per node for `nvidia_mps`) and
  `tasks` × `cpus_per_task`, over all nodes and the array members that may run
  together. A job that asks for more than a budget is rejected.
- A waiting job holds back only later jobs that need what it waits for: a job
  without GPUs does not wait for one. A job whose cluster cannot be reached holds
  back nobody, also not jobs of other clusters that need the same GPUs or CPUs.
- Its place is free when the scheduler reports the job finished, or has not
  known it for five minutes. If the scheduler reports it as running after all,
  molq follows it again. Jobs submitted while no budget was set, or by
  another program or registry, are not counted.
- A submission whose outcome is unknown, for example because the connection
  broke, keeps its place while molq searches for it. It has failed when the
  scheduler answers, after 15 minutes, that it has no such job. If nobody
  answers, cancel the job after 15 minutes: molq then gives up on it and frees
  its place, but the scheduler may still run it.
- Waiting jobs start only while a `molq serve` process runs. Every 15 seconds it
  asks the schedulers about the unfinished jobs, so a finished job
  frees its place without anybody asking for its status. It also opens and
  closes [machines](schedulers.md#open-and-close-the-machine). Without one they wait in the registry. The registry keeps the
  request, with its environment variables, until the job starts.

### Priority

`scheduling.priority` is a whole number from 0; higher goes first, and a job
without one has 0, no preference. It means the same everywhere:

- jobs that wait in molq, for a budget or a machine, are submitted in this order;
- jobs that wait for the [capacity](schedulers.md#share-one-machine-without-a-batch-system)
  of a Shell machine start in this order;
- a batch scheduler gets a number above 0 as its native priority. The site decides what
  it does there, and limits the range: ordinary users of Slurm can often only
  lower a priority, OpenPBS takes up to 1023, and LSF up to the site's
  `MAX_USER_PRIORITY`. A number that the site refuses fails the submission.

Jobs of equal priority go in the order of submission.

## Preferences

Preferences record how you, or an agent working for you, use a destination.
They live in the registry beside the settings and go through the
service like any other request. molq applies them only as described here and
never chooses a partition, account or preset on its own.

A **preset** is a named request fragment: resources, scheduling, env and cwd,
as in cluster defaults. Add a `note` to explain the choice and `cluster` to
limit the preset to one destination, since partition names are site-specific.
`preset set` stores that destination's ID.
Submissions name presets explicitly.

```sh
molq preset set lammps-gpu --value '{
  "scheduling": {"partition": "gpu"},
  "resources": {"accelerators": [{"kind": "gpu", "quantity": 1, "scope": "per_node"}]},
  "note": "KOKKOS build is 3x faster on one A100 than on 64 cores",
  "cluster": "hpc"
}'
molq preset set cp2k-cpu --value '{"resources": {"tasks": 64}, "scheduling": {"partition": "cpu"}}'
molq preset list
molq job submit hpc --project-root /home/me/proj --preset lammps-gpu -- lmp -in in.lmp
```

A **project binding** gives one destination's defaults, usually the account to
charge, to every submission whose project root is the bound path or lies under
it. The nearest bound ancestor wins. Use an absolute path on the target. molq
first matches the resolved project root (symlinks followed), then the path as
given to `--project-root`, so binding either form works.

```sh
molq project set hpc /home/me/proj --account chem-2026 --note "grant 42"
molq project list hpc
molq project remove hpc /home/me/proj
```

A submission starts from these layers, each overriding the one before:

1. cluster `defaults`;
2. the project binding;
3. presets, in the order named;
4. the fields in the request itself.

`resources` and `scheduling` merge per field, `env` per variable, and `cwd`
takes the last value. `job preview` prints the merged spec and an `applied`
object naming the project binding and presets. `jobs.validate` has no project
root, so it applies presets only. A missing preset, or one limited to another
cluster, is `INVALID_INPUT`.

### Queue waits

`molq job queue-wait CLUSTER` groups your own jobs by native partition,
account and QoS. For each group it reports how many started in the window
and their wait statistics (`median`, `p90`, `max` seconds from submission to
start), how many are pending now with the longest current wait, and the
scheduler's earliest start forecast. The window defaults to the last 24 hours;
pass `--since` and `--until` as RFC3339 times. The figures come from native
accounting and the live queue each time. Nothing is stored. Use them to decide
whether a preset or project binding should change, then change it explicitly.

```json
{"partition": "gpu", "account": "chem-2026", "qos": "normal",
 "started": 12, "wait_seconds": {"median": 840, "p90": 5400, "max": 9000},
 "pending": 2, "pending_wait_seconds_max": 3100,
 "next_estimated_start_at": "2026-12-12T15:00:00Z"}
```

Job snapshots carry the same native `partition`, `account`, `qos` and, for
queued Slurm and PBS jobs, `estimated_start_at`. A queued job's
`started_at` stays null; the forecast is not a start.

Python and TypeScript expose the same operations as `mq.presets` and
`cluster.projects`, a `presets` argument on submit, preview and validate, and
`cluster.queue_wait()` / `cluster.queueWait()`. Raw RPC: `presets.list`,
`presets.get`, `presets.set`, `presets.remove`, `projects.list`,
`projects.set`, `projects.remove` and `jobs.queue_wait`.

## What is kept, and for how long

The registry is one SQLite file with five tables: `settings`, `clusters`,
`machines`, `jobs` and `job_output`. Clients never open it. Except on Windows, only
your user can read it and the `-wal` and `-shm` files beside it (mode 0600). If
another process changes a cluster in the same registry, a running `molq serve`
uses the new definition from the next call on.

Every submission is a row in `jobs` before its scheduler hears of it. While a job
runs, its state comes from the scheduler. When it has ended, the running
`molq serve` process

1. stores how it ended, and its `stdout`, `stderr`, `gpu` and `watchdog` files,
   compressed;
2. deletes these files and molq's own receipts from
   `<project_root>/.molq/jobs/<run_id>`, and the directories that are then empty.

Files the job itself wrote there stay. So does an output file of more than
768 KiB; status and `job logs` answer the same way in all cases. On a batch
scheduler this happens a minute after the job has ended, because its files may
need that long to be complete on a shared file system.

If the output cannot be saved, molq keeps trying for 24 hours, or for one hour when
the job runs on a machine that molq opened. Only the time of really trying counts,
not the time while `molq serve` did not run or the computer slept. After that, or at
once if the run directory is missing, the job has ended and the `error` in its
`native_diagnostic` says why the output is not there.

Three days after the end, the row and the output are deleted, with any output file
that was too large to store. A `request_key` can be used again from then on. The
row of a job that a waiting job depends on stays until that one has started. A
job that its scheduler stopped reporting without an end keeps its files for the
same three days; if the scheduler reports it as running again, molq follows it
again and deletes nothing.

On its first start, this version upgrades the registry of the version before it.
Stop every old serve and stdio process first and let the jobs finish. Clusters
and unfinished jobs stay; the receipts of finished submissions are deleted.

SSH connection options belong in OpenSSH configuration. molq does not read
`MOLQ_*` environment variables. See [watch configuration](plugins.md#defaults)
for cadence and notification routes.
