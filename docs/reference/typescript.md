# TypeScript

Use a destination as a function decorator. Yield `JobSpec`, receive `Job`, and
return your result. Node operations use `async/await`.

## Define and submit

Install molq so its executable is on your PATH. Then:

```typescript
import {Job, JobSpec, submit} from "@molcrafts/molq";

const local = await submit("dev", "local", {projectRoot: "/absolute/project"});

const hello = local(function* (name: string) {
  const job = yield JobSpec.argv(["echo", `hello ${name}`]);
  return job;
});

try {
  const job = await hello("molq");
  await job.wait(30);
  if (job instanceof Job) console.log(JSON.stringify(await job.logs()));
} finally {
  await local.close();
}
```

`local(function* (...) {...})` decorates a top-level function. TypeScript's `@`
syntax applies to class members, so top-level functions use this form.

The decorator accepts the target directory as `projectRoot`. Jobs run in
`<project_root>/.molq/jobs/<run_id>` by default.
Later scripts select it with `submit("dev", {projectRoot: "/absolute/project"})`. Explicit bindings must match the
existing destination. Node starts a temporary service when needed.

Decoration preserves argument and return types and the function's `this`.
Each yield submits one allocation. Ordinary functions return normally without
submitting; failures propagate without automatic resend.

## HPC destinations

```typescript
const hpc = await submit("hpc", "slurm", {
  projectRoot: "/shared/project",
  transport: {kind: "ssh", alias: "research"},
  launcher: "srun",
  defaults: {
    resources: {tasks: 1, cpus_per_task: 2},
    scheduling: {account: "your-project"},
  },
});
```

Choose your site's alias, root and account. Register once, then use
`submit("hpc", {projectRoot: "/shared/project"})`. SSH destinations follow your OpenSSH configuration.

## Connection settings

Choose a separate registry or an existing configuration file for Node:

```typescript
const local = await submit("dev", "local", {
  projectRoot: "/absolute/project",
  registry: "./registry.db",
  config: "./config.json",
});
```

`command` replaces the command line of the service. Without it, Node starts
`client.executable` of the [configuration](../configuration.md#shared-service) in use,
or `molq` on your PATH. The service answers one request at a time; the time limit of a
request starts when it is sent, so waiting behind others does not count.

For a shared service or a browser application, pass its connection settings:

```typescript
import {submit, JobSpec} from "@molcrafts/molq";

const hpc = await submit("hpc", {
  projectRoot: "/shared/project",
  endpoint: "http://127.0.0.1:17891",
  token: "replace-with-your-own-token",
});

const hello = hpc(function* () {
  const job = yield JobSpec.argv(["echo", "hello"]);
  return job;
});

try {
  const job = await hello();
  await job.wait(30);
} finally {
  await hpc.close();
}
```

The browser entry requires a reachable shared service. Node supports stdio and
shared services with the same API; no separate HTTP factory is needed.

## Requests and handles

SDK calls are silent. Use `JSON.stringify(...)` when writing results to stdout.

`JobSpec.argv([...])` constructs a typed single-command specification. For an
execution plan, supply a full `JobSpec` object. Request fields use snake_case.

| Object | Operations |
|---|---|
| Destination | Decorate a function; `submit`, `validate`, `preview` (each takes `presets`), `list`, `history`, `queueWait`, `observe`, `definition`, `update`, `remove`, `transfer`, `closeMachine`, `close`; `projects.list`, `set`, `remove` |
| `Job` | `status`, `wait`, `logs`, `cancel`, `requeue` |
| `JobCollection` | `status`, `observe`, `wait`, `cancel` |
| `Molq` | Registry, `presets.list`, `get`, `set`, `remove`, saved references, batches, direct RPC and connection lifetime |

`list` returns the jobs of the machines that answered; `coverage.errors` names the
others. `list({limit: 200})` returns one page, and `after` takes its `next_after`.
`observe(cursor, projectRoot, {changesOnly: true})` leaves out the snapshots;
`JobCollection.observe` has the same option after the cursor. `closeMachine({force: true})` closes the
[machine](../schedulers.md#open-and-close-the-machine) of a destination even when it
has unfinished jobs or does not answer. `transfer(source, destination, path,
{timeoutSeconds: 600}, "-a")` limits a copy to 1–3600 seconds, 90 by default. Both
destinations must belong to one registry.

All durations, including wait, RPC timeout and status `maxAge`, are **seconds**. Save
`job.ref` to return later. Array submissions return a `JobCollection` with
`refs` for its elements. Closing a connection leaves accepted jobs running.

`MolqError` carries structured error data. An unknown mutation outcome must be
reconciled before another submission. Repeat the original request with its
supplied request key to reconcile across serve restarts.
