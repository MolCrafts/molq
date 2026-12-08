# molq

[![CI](https://img.shields.io/github/actions/workflow/status/MolCrafts/molq/test.yml?label=CI)](https://github.com/MolCrafts/molq/actions/workflows/test.yml)
[![PyPI](https://img.shields.io/pypi/v/molcrafts-molq?label=PyPI)](https://pypi.org/project/molcrafts-molq/)
[![License](https://img.shields.io/badge/license-BSD--3--Clause-blue)](LICENSE)

molq is a job queue for running commands on a local machine and on HPC batch
schedulers. It submits, inspects, waits for and cancels jobs on a local Bash
shell, Slurm, OpenPBS and LSF, and reaches remote clusters through the system
OpenSSH. The scheduler logic is one service written in Go, shipped as a single
executable inside the Python package. It is used through the `molq` command
line, a synchronous and an asynchronous Python API and a TypeScript SDK, all of
which are clients of the same JSON-RPC interface.

Every batch scheduler has its own directives, resource vocabulary, state names
and accounting commands, so a submission script is tied to one site, and the
tools that hide those differences usually keep a second copy of the job state
in their own database, which drifts from what the scheduler reports. molq is
built around one description of a job: a single allocation with separate
resources, scheduling and execution sections, which each scheduler either
renders exactly or rejects, and never approximates. That logic is implemented
once, in the service, behind one RPC contract, so the command line and every
SDK behave identically and no language reimplements it. The native scheduler
remains the source of truth for job state: the registry stores cluster
definitions and submission records, and state and history come from the
scheduler, or for the local shell from the receipts the job itself leaves, not
from a mirrored job table.

molq has not reached 1.0. This page describes version 0.9.0, which replaces
the 0.8 interface and registry without a compatibility layer; the RPC protocol
carries no independent version before 1.0. See the
[release notes](docs/release-notes.md) before upgrading from 0.8.

## Installing molq

| Interface | Package | Install |
| --- | --- | --- |
| Python ≥ 3.12 and the `molq` command | PyPI `molcrafts-molq` | `pip install molcrafts-molq` |
| TypeScript, Node.js ≥ 22 | npm `@molcrafts/molq` | `npm install @molcrafts/molq` |

The Python wheel contains the compiled service and needs no Go toolchain.
Wheels are built for Linux (glibc and musl) and Windows on x86_64 and arm64,
and for macOS 12 or later on Intel and Apple silicon. Local execution requires
Bash on Linux or macOS; on Windows molq controls remote clusters only. Remote
clusters require the system OpenSSH client, and file transfer requires rsync.
The Slurm, PBS or LSF commands must already be available to the account on the
target. The TypeScript SDK contains no scheduler code: under Node.js it starts
the installed `molq` executable, and in a browser it connects to a running
`molq serve`.

See the [installation guide](https://docs.molcrafts.org/molq/installation/)
for the details.

## Building from source

Building requires Go 1.26 or later (the version is fixed by `go.mod`),
Python 3.12 or later with [uv](https://docs.astral.sh/uv/), and Node.js 22 for
the TypeScript SDK. The service executable is compiled into the Python package
tree before the package is installed.

```bash
git clone https://github.com/MolCrafts/molq.git
cd molq
mkdir -p src/molq/_bin
go build -o src/molq/_bin/molq ./cmd/molq
uv sync --extra dev
CGO_ENABLED=0 go test ./...
uv run pytest
npm --prefix sdk/typescript ci
npm --prefix sdk/typescript test
```

The Go tests cover the service, including the scheduler mappings against
command fixtures and real local shell execution; the Python tests cover the
client. The RPC schema is declared in `tools/build_contract.py`; the contract
file, the Python wire types, the asynchronous Python client and the TypeScript
types are generated, and `uv run python tools/check_generated.py` fails when a
generated file is out of date.

## Example

A cluster is bound once and then used as a decorator. The decorated function
is a generator: each `yield` of a `JobSpec` submits one allocation and receives
its `Job`. On the local shell:

```python
from pathlib import Path

from molq import JobSpec, submit

local = submit("local", "local", project_root=Path.cwd())


@local
def hello(name):
    job = yield JobSpec.argv(["echo", f"hello {name}"])
    return job


job = hello("molq")
result = job.wait(timeout=30)
print(result["completion"]["successful"], job.logs()["text"])
local.close()
```

On a batch scheduler the allocation and the queue settings are stated
separately from the command. Here `hpc` is a cluster that has already been
registered:

```python
from molq import JobSpec, Resources, Scheduling, submit

hpc = submit("hpc", project_root="/shared/project")


@hpc
def simulate():
    job = yield JobSpec.argv(
        ["python", "simulate.py"],
        resources=Resources(tasks=1, cpus_per_task=4, time_limit_seconds=600),
        scheduling=Scheduling(account="your-project"),
    )
    return job
```

The command line performs the same operations and prints JSON. A job is
addressed afterwards by the reference returned when it was submitted:

```bash
molq cluster register --definition @hpc.json
molq job submit hpc --project-root /shared/project --spec @job.json
molq job wait --ref @ref.json --timeout 600
molq job logs --ref @ref.json
```

Complete programs are in [`examples`](examples).

## Capabilities

- Schedulers
  - Local shell: detached Bash jobs with launch and exit receipts
  - Slurm: nodes, tasks, CPU budgets, memory, time limits, GPUs, NVIDIA MPS,
    dependencies, native `srun` steps, job arrays, requeue
  - OpenPBS: select-based task layout, per-node memory and GPUs, time limits,
    dependencies
  - LSF: single-node jobs with one CPU per task, time limits, dependencies
- Job description
  - `Resources`: nodes, tasks, CPUs per task, memory per node, time limit,
    accelerators
  - `Scheduling`: name, comment, partition, account, QoS, reservation,
    priority, exclusive use, dependencies, arrays, requeue
  - `Execution`: units with their environment and working directory, combined
    into plans with `Sequence` and `Parallel`
  - MPI launch with explicit ranks and threads through the launcher configured
    for the cluster
  - Dependency conditions: `after`, `after_success`, `after_failure`,
    `after_started`
  - Command environments: Conda, uv, Docker, Apptainer
- Job lifecycle
  - Validation and preview of the rendered script without submitting
  - Submit, status, wait, cancel; requeue on Slurm
  - Request keys that reconcile a submission whose response was lost
  - Saved job references that a later process uses to return to a job
- Monitoring
  - States: `queued`, `running`, `succeeded`, `failed`, `cancelled`,
    `timed_out`, `unknown`
  - Status freshness: `live`, `bounded`, `cached`
  - Queue listing and history: by saved reference on every scheduler, by time
    range on Slurm
  - Change observation with cursors, and event subscriptions over WebSocket
  - `molq watch`: periodic sampling, one JSON line per change, optional HTTP
    notification endpoint
- Files and logs
  - Bounded reads of job standard output and standard error
  - `molq transfer`: rsync between a local path and a cluster
  - `molq.Path`: a `pathlib`-style path that names its cluster
  - Artifact manifests (`OutputPath`, `Glob`, `Catalog`), `CopyArtifact`,
    `SharedPathArtifact` and `Workspace` for named outputs and shared
    directories
- Service
  - Transports: local, and SSH through the system OpenSSH, reusing an existing
    `ControlPath` master
  - RPC: JSON-RPC 2.0 over stdio, HTTP and WebSocket, with bearer-token
    authentication on the network endpoints
  - Storage: one SQLite registry of cluster definitions and submission records;
    settings and presets in a JSON or YAML file
- Clients
  - Command line: `cluster`, `job`, `transfer`, `serve`, `watch`, `rpc`,
    `discover`, `ping`, `health`, `doctor`
  - Python: `submit` and `Molq`, and the asynchronous `asubmit` and
    `AsyncMolq`
  - TypeScript: Node.js over stdio, browsers over HTTP

A request that a scheduler cannot represent exactly is rejected. The
[scheduler mappings](https://docs.molcrafts.org/molq/schedulers/#scheduler-mappings)
list the limits of each one.

## Documentation

- [The manual](https://docs.molcrafts.org/molq/) covers installation, the
  concepts and each interface.
- [Quickstart](https://docs.molcrafts.org/molq/getting-started/): a local job
  from Python and from the command line, and returning to it later
- User guide: [clusters](https://docs.molcrafts.org/molq/schedulers/),
  [submitting jobs](https://docs.molcrafts.org/molq/jobs/),
  [following jobs](https://docs.molcrafts.org/molq/monitoring/),
  [files and logs](https://docs.molcrafts.org/molq/remote-files/),
  [GPUs and NVIDIA MPS](https://docs.molcrafts.org/molq/nvidia-mps/),
  [watch and notifications](https://docs.molcrafts.org/molq/plugins/) and
  [configuration](https://docs.molcrafts.org/molq/configuration/)
- Reference: [Python API](https://docs.molcrafts.org/molq/api/),
  [TypeScript](https://docs.molcrafts.org/molq/reference/typescript/),
  [command line](https://docs.molcrafts.org/molq/cli/) and
  [RPC methods and errors](https://docs.molcrafts.org/molq/reference/utilities/)
- [Design principles](docs/spec/molq-1-0-principles.md) and
  [runtime specification](docs/spec/molq-1-0-runtime-spec.md): the rules the
  implementation follows
- [Issue tracker](https://github.com/MolCrafts/molq/issues)

## Directory organization

- [`cmd/molq`](cmd/molq): The `molq` executable: command-line parsing, output
  and the `serve` entry point
- [`serve`](serve): The service: dispatch, submission, observation, history,
  files and transfers
- [`scheduler`](scheduler): The Shell, Slurm, PBS and LSF schedulers:
  rendering, submission, queries and state normalization
- [`transport`](transport): Local and SSH process and file operations on the
  target
- [`registry`](registry): The SQLite registry of clusters and submission
  records
- [`config`](config): The settings and presets file
- [`rpc`](rpc): JSON-RPC over stdio, HTTP and WebSocket
- [`protocol`](protocol): The RPC contract, `contract.json`, and its loader
- [`client`](client): The RPC wire used by the Go clients
- [`watch`](watch): The `molq watch` client
- [`architecture`](architecture): Tests that keep clients from importing the
  service packages
- [`src/molq`](src/molq): The Python package `molcrafts-molq`, including the
  generated wire types
- [`sdk/typescript`](sdk/typescript): The TypeScript SDK `@molcrafts/molq`
- [`examples`](examples): Example programs for the Python API
- [`tests`](tests): Tests of the Python client
- [`tools`](tools): Contract and client generators, wheel builder and release
  checks
- [`docs`](docs): Sources of the manual

## Contributing

Contributions are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) describes the
setup and the rules for schema, scheduler and client changes, and
[AGENTS.md](AGENTS.md) lists the checks a change must pass. Changes are
submitted as pull requests on GitHub.

## License

molq is distributed under the [BSD 3-Clause License](LICENSE).
