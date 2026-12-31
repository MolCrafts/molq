# 0.9.0

molq 0.9.0 replaces the 0.8 API. It provides one Go service with command-line,
Python, async Python, and TypeScript clients.

Before 1.0, there is no independent protocol version or backward compatibility.
The schema is `protocol/contract.json`; `--version` reports the product version.

## In this release

- One allocation model for Shell, Slurm, OpenPBS, and LSF.
- Python `submit(...)` / `asubmit(...)` and TypeScript generator decorators with `yield JobSpec`.
- Explicit resources, scheduling, MPI launch, and composable execution plans.
- Saved job references, batch observation, native history, and bounded log reads.
- Shared status, completion, errors and time units (seconds) across clients.
- JSON output for CLI commands, version and diagnostics; NDJSON for watch. Help is
  text, and the two lists are tables on a terminal.
- An RPC watcher with optional notifications.

See [scheduler mappings](schedulers.md#scheduler-mappings) for representation limits.

## Upgrade from 0.8

Use `submit(...)` to bind a destination, then decorate functions that yield
`JobSpec`. Use `asubmit(...)` for async Python.
`Submitor`, `JobStore`, the previous plugins, and old CLI commands are removed.
The [quickstart](getting-started.md) covers their replacement.

The 0.8 job database is not read, changed or deleted. Use the native scheduler to
follow allocations it has accepted.

Settings, presets and project defaults live in the registry. A running job's state
comes from the native scheduler or its Shell receipts. How a job ended and its
output stay in the registry for 3 days; older history is the scheduler's.

A registry of the 0.9 development version before this one is
[upgraded](configuration.md#what-is-kept-and-for-how-long) on the first start.
Any other layout is refused and left unchanged.
