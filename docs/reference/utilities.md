# RPC and errors

All clients use JSON-RPC 2.0 with named parameters. The service exposes HTTP RPC
at `/rpc`, WebSocket subscriptions at the same path, and newline-delimited stdio.
Before 1.0, there is no independent protocol version or backward compatibility. Frames are limited to 1 MiB and batches to 128 requests.
Mutations require a request ID.

```sh
molq discover
molq rpc jobs.list --params '{"cluster":"hpc"}'
```

`discover` returns the method catalog, the schema of every request (`methods`) and
answer (`results`), and the error kinds with the exit codes of the CLI (`errors`). The canonical schema is
[contract.json](https://github.com/MolCrafts/molq/blob/master/src/molq/protocol/contract.json).
The hello handshake reports protocol and registry identity; it does not negotiate
scheduler resources.

## Methods

| Area | Methods |
|---|---|
| Connection | `molq.hello`, `schema.discover` |
| Login | `connections.authenticate` |
| Clusters | `clusters.list`, `get`, `register`, `update`, `close`, `remove` |
| Submission | `jobs.validate`, `preview`, `submit` |
| State | `jobs.get`, `get_many`, `list`, `history`, `queue_wait`, `observe` |
| Native job control | `jobs.cancel`, `cancel_many`, `requeue` |
| Events | `events.subscribe` |
| Logs | `logs.read` |
| Files | `files.transfer`, `stat`, `list`, `read`, `read_many`, `resolve`, `write`, `mkdir`, `remove`, `rename`, `touch`, `chmod`, `symlink` |
| Settings | `config.get`, `set` |
| Presets | `presets.list`, `get`, `set`, `remove` |
| Project bindings | `projects.list`, `set`, `remove` |

Names in a row share the first method's prefix. Subscriptions passively deliver
already observed events; they do not sample the scheduler.

## Errors

Error data contains `kind`, `message`, `outcome`, and `context`. Python exposes
these through `MolqError`, which can be pickled:

```python
import json

from molq import MolqError, submit

hpc = submit("hpc")
try:
    job = hpc.submit(spec, project_root="/shared/project")
except MolqError as error:
    print(json.dumps(error.to_wire(), ensure_ascii=False))
finally:
    hpc.close()
```

| Outcome | Meaning |
|---|---|
| `not_applied` | The mutation was not applied |
| `applied` | The operation took effect |
| `unknown` | It may have taken effect; reconcile before resending |

In a batch, an answer that is too large becomes `PARTIAL_FAILURE` under its own ID; for a
mutation its outcome is `unknown`. When a connection fails, `context.detail` says why. A disconnected or timed-out mutation can return `OUTCOME_UNKNOWN`. Check native
scheduler state or the affected configuration before another mutation. Clients
do not automatically resend. The `request_key` of a submission is stored with the
job until 3 days after its end, across restarts; repeating it returns the same job.
The `request_key` of a cancellation is remembered for up to 10 minutes and 1024
operations in one service.

The [exit codes of the CLI](../cli.md#exit-codes) list every `kind`. A program of
your site can add its own.

::: molq.errors.MolqError
