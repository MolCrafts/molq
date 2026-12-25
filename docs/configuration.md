# Configuration

The default configuration is `~/.molcrafts/molq/config.json`. Select another JSON
or YAML file with `--config`. Configuration files are used individually, not merged.

## Temporary service

With no endpoint, the CLI starts a temporary stdio service. Python does the same
with `Molq()`. Cluster definitions persist in the default registry at
`~/.molcrafts/molq/registry.db`.

Choose separate files for a project:

```python
import json

from molq import Molq

mq = Molq(registry="./registry.db", config="./config.json")
print(json.dumps(mq.clusters.list(), ensure_ascii=False))
mq.close()
```

```sh
molq --registry ./registry.db --config ./config.json cluster list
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

For HTTP connections, the registry and settings file belong to the service.
`Molq(config=...)` selects a temporary service's file; it does not select an HTTP
endpoint from the file's `client` section. The CLI does read that section.

## Settings

```json
{
  "settings": {"cache_max_entries": 4096, "cache_max_age": 5}
}
```

```sh
molq rpc config.get --params '{"key":"cache_max_age"}'
molq rpc config.set --params '{"key":"cache_max_age","value":5}'
molq rpc config.reload
```

`config.reload` applies external edits and resets observation cursors. Invalid
edits leave the previous settings active. `default_cluster` is a saved preference;
RPC operations still require an explicit scope.

## Budgets

`gpu_budget` and `cpu_budget` limit what the unfinished jobs of this molq
installation use together, over all clusters. A job that does not fit is
accepted, waits, and is submitted in order when earlier jobs end:

```sh
molq rpc config.set --params '{"key":"gpu_budget","value":1}'
```

With `gpu_budget` 1, GPU jobs run one after another, whichever cluster they are
for. Without a setting there is no limit. To remove one, delete it from the
file; molq reads budgets again for every submission.

- A waiting job is `queued` with `raw_state` `MOLQ_WAITING`. Its `ref` stays the
  same after the scheduler has the job, and list, status, wait and cancel work
  on it. Its `native_diagnostic` shows the budgets, and an `error` if the
  cluster could not be reached at the last attempt.
- A job counts `accelerators` (one GPU per node for `nvidia_mps`) and
  `tasks` × `cpus_per_task`, over all nodes and the array members that may run
  together. A job that asks for more than a budget is rejected.
- A waiting job holds back only later jobs that need what it waits for: a job
  without GPUs does not wait for one.
- Its place is free when the scheduler reports the job finished, or has not
  known it for five minutes. Jobs submitted while no budget was set, by another
  program or registry, or restarted with `job requeue`, are not counted.
- Waiting jobs start only while a `molq serve` process runs. Every 15 seconds it
  asks the schedulers about the unfinished jobs it counts, so a finished job
  frees its place, and a Lavas job starts and releases its sandbox, without
  anybody asking for its status. Without one they wait in the registry. The registry keeps the
  request, with its environment variables, until the job starts.

## Preferences

Preferences record how you, or an agent working for you, use a destination.
They live in the configuration file beside settings and go through the
service like any other request. molq applies them only as described here and
never chooses a partition, account or preset on its own.

A **preset** is a named request fragment: resources, scheduling, env and cwd,
as in cluster defaults. Add a `note` to explain the choice and `cluster` to
limit the preset to one destination, since partition names are site-specific.
`preset set` stores that destination's ID; a hand-edited file may use its name.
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

## Layout upgrade and legacy maintenance

Stop every old serve and stdio process using the registry. Back up
`registry.db` and `submissions/<registry-id>/` and remove
`job_retention_days` from the configuration. On open, the new runtime imports
legacy submission evidence into the existing SQLite database. Imported keys
remain reserved and return `CONFLICT` on new submissions. Run
`maintenance.prune_submissions` to remove only files verified against the
SQLite copy. The result reports removed and retained filenames.

Old archives are preserved during upgrade. Inspect a cluster's archive, then
choose specific verified duplicates to delete:

```sh
molq rpc maintenance.inspect --params '{"cluster":"hpc"}'
molq rpc maintenance.prune --params '{"cluster":"hpc","entries":["0123456789abcdef0123456789abcdef"]}'
molq rpc maintenance.prune_submissions
```

Inspection checks the local manifest and returns an optional `after` value
for the next page. For a removed cluster, inspect by its original cluster ID. Pruning checks the manifest again and verifies the remote copy. It deletes only
serve-host archive files whose complete matching copy is still present on the
target. Interrupted copies, mixed archives, and the only known copies of
logs or Shell receipts stay available for manual export. The new runtime does
not look up old Shell runs through these archives.

SSH connection options belong in OpenSSH configuration. molq does not read
`MOLQ_*` environment variables. (The `lavas` image preparer shipped in
`molq.lavas` reads `LAVAS_CLUSTER_FILE`, the path of its cluster definition;
see [Lavas](lavas.md#image-preparation-lavas-preparer).) See [watch configuration](plugins.md#defaults)
for cadence and notification routes.
