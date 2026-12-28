# AGENTS.md — molq

The single instruction file for every coding agent in this repository (Claude
Code reads it natively; Codex and others read it by name). The repository
carries no `.claude/` tree: stable decisions live here, and step-by-step
procedures live as standard Agent Skills in `.agents/skills/`.

## What this is

molq submits and observes jobs on HPC schedulers (Slurm, PBS, LSF) and local
Shell through one serve process, written in Go, and peer clients over public
RPC: the CLI, the Python sync/async OOP SDK, the TypeScript SDK and
`molq watch`. There is no web UI.

**0.9.0 development contract.** The architecture principles in
`docs/spec/molq-1-0-principles.md` and the concrete contract in
`docs/spec/molq-1-0-runtime-spec.md` apply to 0.9.0. This is a breaking
replacement: do not restore Submitor, JobStore, the old plugins/CLI or
backward compatibility.

## Design preferences

### Ownership and dependencies

- **Clients are peers over public RPC.** The CLI, the Python sync/async OOP
  SDK, the TypeScript SDK and `molq watch` may share wire codecs and value
  constructors, but must not wrap another client's façade or import
  Scheduler, Transport, registry or serve services for business operations.
  The `molq serve` process entry point assembles the service only.
- **One serve implementation, in Go**: protocol, registry, scheduler,
  transport, observation and RPC. No extra backend/driver/engine/controller
  abstraction or internal service boundary. Do not put the service back in
  Python.
- **Scheduler is the implementation abstraction.**
  `SlurmScheduler`/`PBSScheduler`/`LSFScheduler`/`ShellScheduler` own native
  resource/directive/dependency/launcher mapping, rendering,
  submit/query/history/cancel and native state normalization. Runtime does
  not branch on Scheduler names for business logic. Transport is orthogonal
  and owns bounded target I/O.
- **Transport, Scheduler and Lifecycle are orthogonal**: files and commands,
  jobs, and opening or closing the machine. A platform program overrides
  `open`, `status` and `close` (`molq/lifecycle.py`, `lifecycle/`) and nothing
  else; when to open or close, queueing, budgets, files and jobs are molq's
  (`serve/machine.go`). A machine's state lives only in the table `machines`.
- **Every one of them, and the image builder, can be a program of the site**:
  `{command, config}` in the cluster definition (`docs/programs.md`). A program
  knows how to do one thing on its platform. Schemas, scripts, queueing, budgets,
  files, recovery and cleanup are molq's; platform names never appear in Go.
- **A job with its own image gets its own machine** (`serve/image.go`): molq
  copies its mounts there and its results back; the lifecycle gets the image name.
- **No capability inventory, probing, feature negotiation or fallback.**
  Validation proves schema validity and exact representation only; real
  scheduling resources and permissions remain native decisions.

### Registry, config and job files

- **One SQLite registry on the serve host, five tables**: `settings`,
  `clusters`, `machines`, `jobs`, `job_output` (`registry/schema.go`). Nothing
  else is written on the serve host. Clients never open the registry.
- **The configuration file holds only what a process needs before it can ask
  serve**: the listen address and the client connection. Settings, presets and
  project defaults are in the registry. Do not read `MOLQ_*` environment
  variables.
- **Budgets are molq's, not a Scheduler's or a plugin's.** `gpu_budget` and
  `cpu_budget` limit the unfinished jobs of all clusters together. The one
  wrapper around every Scheduler (`serve/tracked.go`) applies them;
  submissions without room wait in `jobs`, in order.
- **While a job runs, its scheduler or its Shell receipts are the truth.**
  Submissions name a target project root and run beneath
  `<project_root>/.molq/jobs`. Once the end is confirmed, serve stores it with
  the output and deletes molq's own files there by name (`serve/output.go`),
  never the user's; the row goes 3 days later. No other state history.
- **Cluster stores destination semantics only**: ID/name,
  Scheduler and Transport or lifecycle binding, SSH alias, defaults and necessary site
  launcher/dialect configuration. No cadence or notification policies.
- **One registry normally has one active serve process**; temporary stdio is
  the no-service mode. Independent instances do not share
  cache/events/cursors.

### Observation and concurrency

- **The serve process owns canonical snapshots/completion and scoped
  diff/events.** `molq watch` chooses cadence, backoff and notification and
  uses RPC only. Notifications fail open. Subscriptions passively deliver
  already observed events.
- **Asynchronous bounded subprocesses** and Cluster/batch concurrency. No
  permanent Job coroutine/timer/session. No retry/workflow/MPS manager.
- **OpenSSH owns SSH configuration/multiplexing.** Invoke system
  `ssh`/`rsync` and never shut down user masters. When an alias already has
  a ControlPath, use that master instead of a private one.

### Public model and wire contract

- **Job is one allocation**, with independent Resources/Scheduling/Execution.
  Execution units compose through UnitRef/Sequence/Parallel; each unit
  appears once. Single-unit argv stays simple. Memory is decimal-string
  bytes per node. MPI and CPU/task budgets are explicit. `nvidia_mps` is a
  formal Scheduler resource; no automatic MPS launch or whole-GPU fallback.
- **Python request values are frozen dataclasses.**
  Molq/Cluster/Job/JobCollection are RPC-only OOP handles.
- **No protocol version before 1.0.** The protocol has no independent
  version and no backward compatibility. RPC uses JSON-RPC 2.0 with named
  params, 1 MiB frames, 128-request batches and structured errors.
- **CLI output is JSON with stable exit semantics.** On a terminal,
  `cluster list` and `job list` print a table; `--json` or a pipe keeps the
  JSON object. `--help` is text. A transport failure keeps its own kind and
  diagnostic.
- **Generated code is never edited directly.** Edit `tools/build_contract.py`
  for schemas and the mutation list, `tools/contract_results.py` for results and
  error kinds, and `src/molq/client/objects.py`,
  `jobs.py` and `preferences.py` for the Python projection, then regenerate
  `protocol/contract.json`, `protocol/types.py`, the async projection and
  the TypeScript types. The TypeScript build compiles the SDK only.
- **The contract owns the mutation list.** Every client reads which methods
  are mutations from the contract; do not keep a separate list. The same holds
  for the error kinds and their exit codes.

### Code and failure rules

- **No import side effects.**
- **Keep source modules below 800 lines.**
- **Preserve user data and accepted native jobs** during failures/client
  exit. Mutation disconnection means uncertain outcome; no automatic
  resend/fallback.
- **One-off submissions** pass argv, inline JSON or `--spec @-`. Put
  transient specs, scripts and local test outputs in an OS temporary
  directory. For test builds and other temporary files needed on HPC compute
  nodes, use a shared scratch directory on the target and keep `~/work` for
  project files.

## Testing

Go tests cover the serve process, including scheduler fixtures and local
Shell execution. Python tests in `tests/v09` cover the client.

- **Use real SQLite and temporary files.**
- **Do not claim fixture tests prove live HPC resources.**
- **Platform split.** Windows checks cover the remote control plane;
  POSIX/Bash local execution runs on Linux/macOS.

## Build and gates

Every check below is required:

```bash
uv run python tools/build_contract.py
uv run python tools/generate_clients.py
uvx pre-commit run --all-files
tools/ci.sh contract docs go race package python typescript
```

`tools/ci.sh` is the one definition of the checks, and `.github/ci.toml` says
when each task runs. A commit runs Ruff on its own files; a push runs the push
checks it affects (contract, go, python, typescript); `master` runs every check,
then the Go and Python tests on macOS and the control plane on Windows. The scheme
is described in
[molcrafts-ci](https://github.com/MolCrafts/molcrafts-ci/blob/dev/docs/ci.md).
`tests/v09/test_ci_parity.py` fails if a check bypasses the script or a task has
no check. Set up once per machine, then once per clone:

```bash
uv tool install "molcrafts-ci @ git+https://github.com/MolCrafts/molcrafts-ci@v1"
uvx pre-commit install
```

The wheel build compiles the current platform binary into the package.

## Documentation

No project-specific documentation rules beyond the `docs/` site; the 1.0
specs in `docs/spec/` are the normative contract.

## Workflow

No project-specific workflow rules are recorded here; see `CONTRIBUTING.md`
and `RELEASING.md`.
