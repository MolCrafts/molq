# External schedulers

A platform that is not a batch scheduler reachable by a command (for example a
container job API) is added as an **external Scheduler**: a separate program
that the serve process starts and talks to. The Go core has no platform code
for it.

## Cluster definition

```json
{
  "name": "lavas",
  "scheduler": "external",
  "transport": {"kind": "none"},
  "external": {
    "command": ["/opt/venv/bin/molq-scheduler-lavas"],
    "name": "lavas",
    "timeout_seconds": 60,
    "max_concurrency": 4,
    "config": {"api": "https://lavas.example", "api_key_env": "LAVAS_API_KEY"}
  }
}
```

- `command` is an argv on the serve host, run without a shell. It inherits the
  serve process environment, so credentials stay in environment variables.
- `config` is passed to the process verbatim. molq does not interpret it.
- `transport` is required for an external Scheduler (there is no implicit
  `local`), and only an external Scheduler may use `none`.
- `transport: none` means the serve process performs no target I/O for this
  cluster: `logs.read`, `files.*` and `files.transfer` return
  `TRANSPORT_UNAVAILABLE`. Job logs live where the external Scheduler puts them
  (`stdout_path` / `stderr_path` in snapshots).
- `external` is required when `scheduler` is `external` and rejected otherwise.

## Process model

One long-lived child per cluster, started on first use and restarted on the
next call after it exits. Calls are bounded by `max_concurrency` and
`timeout_seconds`. A child that sends no frame at all while a call waits out
its whole timeout is treated as wedged: serve kills it, logs
`stopped unresponsive process`, and the next call starts a fresh one. Calls
still waiting on it fail as an exit (`OUTCOME_UNKNOWN` for mutations). A child
that is slow on one call but still answers others is kept.
Child stderr is forwarded line by line to the serve log.
Changing or removing the cluster, or stopping serve, closes the child's stdin
and lets it finish dispatched calls; accepted jobs are never cancelled.
A request still holding the replaced binding gets `SCHEDULER_UNAVAILABLE`
(`dispatched: false`) instead of starting a new child.

## Protocol

JSON-RPC 2.0, one UTF-8 line per frame, 1 MiB frames, named params. The
methods and their params/results are the `scheduler_plugin` section of
`protocol/contract.json`; Python types are generated into
`molq.protocol.types` (`SchedulerJob`, `SchedulerSubmitParams`, ...).

| Method | Scheduler call |
|---|---|
| `scheduler.hello` | handshake: `{molq_version, contract_sha256, config}` → `{name, molq_version, contract_sha256}` |
| `scheduler.validate` | `{spec}` → `{}` |
| `scheduler.render` | `{spec, directory, allocation_script}` → `{text}` |
| `scheduler.submit` | `{spec, directory, allocation_script, request_key?}` → `{job}` |
| `scheduler.recover_submission` | `{directory, since, native_id?, name?, indices?, request_key?}` → `{job}` |
| `scheduler.query_many` | `{ids, project_root?}` → `{jobs: {id: job}}` |
| `scheduler.list` | `{project_root?}` → `{jobs: [job]}` |
| `scheduler.history` | `{ids}` → `{jobs: {id: job}}` |
| `scheduler.history_range` | `{since, until}` → `{jobs: [job]}` |
| `scheduler.requeue` | `{job}` → `{}` |
| `scheduler.cancel` | `{job}` → `{result: {outcome}}` |
| `scheduler.connect` | `{job}` → `{connection: {host, user?, port?, proxy_jump?}}` |

`allocation_script` is the allocation-internal Bash script that molq renders
for every Scheduler (units, sequence/parallel plan, env, cwd, MPI launcher from
the cluster's `launcher`), so external Schedulers do not reimplement it.

Before 1.0 the protocol has no version: `contract_sha256` must equal the serve
process's contract digest exactly, otherwise calls fail with
`SCHEDULER_CONTRACT_MISMATCH`. Other kernel errors are `SCHEDULER_UNAVAILABLE`
(cannot start, exited, invalid frame or result, including a `state` outside the
canonical states) and `SCHEDULER_TIMEOUT`. A submit, cancel or requeue that
times out or loses its process returns `OUTCOME_UNKNOWN`; molq does not resend
and reconciles through `scheduler.recover_submission`. Structured errors from
the process pass through unchanged when their `kind` is listed in the
contract's `scheduler_plugin.error_kinds`. Any other kind becomes
`SCHEDULER_UNAVAILABLE` (`OUTCOME_UNKNOWN` for submit, cancel and requeue), and
the original kind is kept in `context.plugin_kind`.

## Python framework

```python
from molq.scheduler_plugin import OutcomeUnknown, SchedulerPlugin, serve_stdio


class MyPlatform(SchedulerPlugin):
    name = "my-platform"          # equals external.name

    def validate(self, spec): ...
    def render(self, spec, directory, allocation_script): ...
    def submit(self, spec, directory, allocation_script, request_key): ...
    def query_many(self, ids, project_root): ...
    def cancel(self, job): ...
    def connect(self, job): ...   # optional: SSH destination for `molq job ssh`


def main():
    serve_stdio(MyPlatform)
```

The framework performs the handshake, dispatch and frame checks, maps
`MolqError` to ErrorData, maps other exceptions to `SCHEDULER_UNAVAILABLE`
(or `OUTCOME_UNKNOWN` during a mutation), and redirects `print` to stderr.
The serve process validates every result against the contract, so a result
the contract rejects fails there (`SCHEDULER_UNAVAILABLE`, or
`OUTCOME_UNKNOWN` for a mutation) with the schema reason in `context.reason`.
Plugins keep no job state; the platform is the job truth.

## Interactive access

`scheduler.connect` returns the SSH destination of an unfinished job. Serve
verifies the job's identity and that it has not finished, then returns the
`Connection` to the client, which runs system ssh as
`ssh [-l user] [-p port] [-J proxy_jump] -- host`. No field may start with
`-`. The plugin decides what is reachable: raise a `MolqError` while a job is
still queued, or when the platform has no SSH endpoint. The default
`SchedulerPlugin.connect` returns `SCHEDULER_UNSUPPORTED`.

A platform that starts machines from an image maps `salloc` to a job that
holds the machine (for example `-- sleep infinity`, or an image whose entry
point runs sshd), `molq job ssh` to `scheduler.connect`, and releasing the
machine to `scheduler.cancel`. Authentication stays in OpenSSH: point
`proxy_jump` at a gateway alias, or tell users which `~/.ssh/config` entry the
returned host needs.

## Image preparation

Image preparation is a client-side hook and never enters serve or the RPC
contract. Preparers register under the `molq.image_preparers` entry point group
and implement `molq.image.ImagePreparer` (`plan`, `prepare`). molq checks that a
prepared reference is `repo@sha256:<64 hex>` and has no built-in preparer in
its core; the molq package ships one optional preparer, `lavas`
([Lavas](lavas.md#image-preparation-lavas-preparer)).

```python
from molq.image import ImageRequest, plan_image, prepare_image

request = ImageRequest(profile={"features": ["python"]}, target="lavas")
plan = plan_image(request, "NAME")      # ImagePlan; builds nothing
image = prepare_image(request, "NAME")  # PreparedImage with a digest reference
```

molq has no image CLI command; a preparer package may ship its own.
