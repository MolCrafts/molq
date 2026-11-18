# Lavas

Lavas is an [external Scheduler](external-schedulers.md) shipped in the molq package as `molq.lavas`. molq's Go serve process starts
`molq-scheduler-lavas` as a long-lived child process for each Lavas cluster.
It forwards every Scheduler call to the child as JSON-RPC 2.0 over stdio, using
the `scheduler.*` methods in molq's contract. The Go core has no Lavas code.

## Mapping

| molq | Lavas job |
|---|---|
| `execution.container.image` (digest only) | `HeadSpec.Image`. `validate` rejects a Job without `container` |
| `execution.container.env` / `.workdir` | `HeadSpec.Env` / `cd` in the wrapper (Lavas has no workdir field) |
| `resources.tasks × cpus_per_task`, `memory_bytes` | `HeadSpec.Resources.Cpu`, `.Memory` (GiB, rounded up). GPU, `nodes > 1` and `time_limit_seconds` are rejected |
| units | A single plain argv unit is executed directly. Anything else runs molq's own allocation script (sequence/parallel/env/MPI launcher), received as `allocation_script` |
| `request_key` | label `molq-request-key`. `recover_submission` looks jobs up by name, run-ID label and this label |
| job name | `molq-<run_id>` (deterministic) |
| platform retries | `RetryCount = 0`, `MaxRetryTimes = 0` |
| storage | `StorageSpec` from `config.storage`. The job directory must lie under `storage.shared_roots`. With `isolate: "job_dir"` (default) only the run directory is mounted (see below) |
| `execution.container.mounts` | Extra `MountOverrides` (for example a read-only input). `target` must equal the shared root that contains `source` |
| state | `JOB_STATE_*` normalised to molq states. The raw value goes in `raw_state`, and `Message`/`Reason` go in `native_diagnostic` |
| logs | The wrapper redirects to `<directory>/stdout` and `<directory>/stderr` on shared storage |

All Lavas wire shapes live in `src/molq/lavas/request.py` and `http.py`. They
are confirmed from the official SDK source (lavas 0.12.0):

- Base URL `http://api.lavas.will`. Auth header `X-API-Key`.
- The `/dynamic` envelope is `{RetCode, Msg, ReqUuid, Result}`.
- `CreateJob` is sent as `{"Action": "CreateJob", "job": {...}}`.
- `CancelJob` takes `{"id"}`.
- `ListJobs` is a `GET` with `filter`, `page`, `pageSize` and `orderBy`.
  `filter` is `JobFilter` JSON (`name`, `id`, `label: "k=v"`, `state`) with
  snake_case keys, as the SDK serialises it.

Job states map to molq states as follows:

| Lavas `JOB_STATE_*` | molq state |
|---|---|
| `ACCEPTED`, `PENDING`, `INITIALIZING` | `queued` |
| `RUNNING`, `UNHEALTHY`, `RESTARTING`, `RECOVERING` | `running` |
| `SUCCEEDED`, `FINISHED` | `succeeded` |
| `FAILED`, `ERROR_FINISHED` | `failed` |
| `CANCELLED` | `cancelled` |
| `UNSPECIFIED`, `EVICTED`, `DELETED` | `unknown` (not terminal) |

A job deleted by `ttl_seconds` loses its final state, so keep the TTL longer
than any wait.

Mutation outcomes are decided like this:

- Nothing was sent (connect failure, TLS failure, pin mismatch, or a missing
  key): the mutation was not applied.
- HTTP 400/401/403/422, or a `RetCode` of 1xxxx (auth) or 20001 (INVALID_PARAMS): rejected
  (`SUBMISSION_REJECTED` / `CANCEL_REJECTED`), not applied.
- The request was sent but no trustworthy answer came back, any other HTTP
  status (408, 409, 429, 5xx, ...), or any other `RetCode`: `OUTCOME_UNKNOWN`. molq then reconciles through
  `recover_submission`, which looks the job up by name, run-ID label and
  request-key label.

Two things are still unconfirmed:

- Lavas exposes no exit code, so `exit_code` is always null.
- Logs are not read through the API (`GetLogs`). The wrapper writes them to
  shared storage.

## Storage isolation

With `storage.isolate: "job_dir"` (the default), a job sees only two things:

- Its own run directory, mounted read-write through
  `StorageSpec.MountOverrides[{MountPath: <root>, SubPath: <relative run dir>, ReadOnly: false}]`.
- Any declared `container.mounts`, for example
  `{"source": "/results/agent/run1/out", "target": "/results", "read_only": true}`.

Every other root in `shared_roots` is added to `ExcludeMountPaths`.

Lavas can only mount storage at its own mount paths. Assuming Kubernetes
`subPath` semantics:

- The run directory appears at the root path inside the container. The wrapper
  `cd`s there and writes `stdout` and `stderr` there.
- A mount's `target` must equal the shared root that contains its `source`.
- Each root takes at most one mount.
- An input cannot share a root with the job directory.

Mounts Lavas cannot place are rejected with `SCHEDULER_UNSUPPORTED`.

Lavas offers no allow-list for storage. Storage types mount their paths unless
they are excluded, and the SDK does not say whether an empty
`WithStorageTypes` means "nothing" or "default" (its default is
`["all-flash", "hdd"]`). Isolation therefore works as a deny-list and fails
closed:

- `storage.mount_paths` must list every mount path the storage types bring
  into a job, including every shared root.
- Each listed path that the job does not use is added to `ExcludeMountPaths`.
- While `mount_paths` is empty, `submit` refuses with `SCHEDULER_UNSUPPORTED`.
  `render` still works for dry runs.
`isolate: "none"` mounts the storage types whole and allows no `mounts`.

Unconfirmed:

- The exact `SubPath` semantics: assumed to be a relative path, created by the
  kubelet if it is missing, with its contents shown at `MountPath`.
- Whether one `MountPath` accepts several overrides.

## What a job receives

- The image is `container.image`, a digest reference. The platform pulls it.
  molq-lavas passes no registry credentials.
- `HeadSpec.Env` is exactly `container.env`.
- The command runs molq's allocation script, which exports `execution.env` and
  each unit's `env`.
- Nothing else is added. `submit` refuses (`INVALID_INPUT`) when any of these
  environments, or the script, contains the Lavas API key or a variable with
  the same name as `api_key_env`.

Residual risk:

- Lavas may inject its own variables or credentials into job pods. This is not
  verified.
- A verifier image with the ground truth baked in lives in Harbor. Trial and
  agent jobs must never be given registry credentials, and must not be able to
  pull that image name from inside the job.

## TLS and credentials

- The internal API is plain HTTP. For an `https://` base URL, TLS is always
  verified. `ca_file` verifies the chain and hostname against a PEM bundle. `pin_sha256` (hex SHA-256 of the DER leaf certificate) pins the
  exact server certificate. When the pin is used alone, it replaces CA trust,
  and the connection closes before any request byte is sent unless the pin
  matches. There is no option that disables verification.
- The API key is read only from the environment variable named by
  `api_key_env`, and only when a request is sent. `render` needs no key and no
  network. Never put the key in a cluster definition.

## Read-only connectivity check

```sh
molq-scheduler-lavas --check --config lavas-cluster.json
# {"username": "...", "valid": true}
```

The key is read from the variable named by `api_key_env`. This makes one
`POST /api_keys/verify` call. It prints only the username and whether the key
is valid. It never prints the key, and it creates nothing.

## Register the cluster and run a dry run

`lavas-cluster.json` points `external.command` at the `molq-scheduler-lavas`
script installed with molq, uses `http://api.lavas.will`, and names the key
variable `LAVAS_API_KEY`. Fill in `user_group` before any real submission.

```sh
MOLQ=molq
REG=./registry.db
mkdir -p "$(dirname "$REG")"

# 1. Register (once). The registry stores only the destination definition.
$MOLQ --registry "$REG" cluster register \
  --definition @lavas-cluster.json

# 2. Dry run: renders the exact Lavas CreateJob JSON. No network, no key needed.
$MOLQ --registry "$REG" --json job preview lavas \
  --project-root /shared/project \
  --spec '{"resources":{"tasks":2,"cpus_per_task":1,"memory_bytes":"4000000000"},
           "execution":{"container":{"image":"harbor.will/wise/compute@sha256:<64 hex>"},
                        "units":[{"id":"main","command":{"kind":"argv","argv":["python","-V"]}}]}}'
```

`result.script` in the output is the request body that `job submit` would send.
Each preview uses a new run ID, so the `molq-<run_id>` name changes from one
preview to the next.

To serve clients over HTTP instead of temporary stdio runtimes, start
`$MOLQ serve --registry "$REG"` in an environment where `LAVAS_API_KEY` is set
(for example `set -a; . lavas.env; set +a` in that shell).
The plugin inherits the serve process environment.

Clusters with `transport: none` have no serve-side file I/O. `logs.read`,
`files.*` and `files.transfer` therefore return `TRANSPORT_UNAVAILABLE`. Read
the logs from shared storage at the job's `stdout_path`/`stderr_path`.
