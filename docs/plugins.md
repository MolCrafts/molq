# Watch and notifications

Follow registered destinations from the command line:

```sh
molq watch --cluster hpc --interval 5
molq watch --cluster hpc --once
```

`watch` samples job state, prints changes as JSON, and backs off after failures.
The first sample establishes a baseline; it does not replay historical
completions. Use `molq job history hpc` to inspect earlier jobs.

Every line is one JSON object:

| `method` | Meaning |
|---|---|
| `events` | A job changed its state; `params` is the change |
| `watch.resync` | The service lost its baseline, for example in a restart. `params.cluster` has a new one; changes in between are not reported, so look at `job history` |
| `watch.coverage` | `params.complete` is `false` when a part of `params.cluster` stopped answering, with the reasons in `params.errors`, and `true` when all of it answers again |

A line without `method` has an `error`. Each condition is printed once, until it changes.
When the connection to a service ends, the watcher opens a new one.

## Defaults

Add a watcher configuration to your configuration file:

```json
{
  "client": {
    "watch": {
      "clusters": ["hpc"],
      "interval": 5
    }
  }
}
```

```sh
molq watch --config ./config.json
```

Pass `--cluster` repeatedly to watch several destinations. If no clusters are
selected, the watcher uses registered destinations.

## Notifications

Set `client.watch.nerve_endpoint` to your receiver URL. Each change is sent as a
JSON `POST` with the event itself, without the envelope that the watcher prints:

```json
{
  "cursor": "...",
  "observed_at": "2026-12-01T00:00:00Z",
  "ref": {"registry_id": "...", "cluster_id": "...", "native_id": "4242", "incarnation": "..."},
  "previous_state": "running",
  "state": "succeeded",
  "terminal": true
}
```

Cadence and notification routing
belong to the watcher configuration, not to a cluster definition.

Delivery failures do not block observations. Slow receivers may miss notifications;
stdout remains the record of observed changes. `watch.resync`, `watch.coverage` and
errors are printed only.

Use a [shared service](configuration.md#shared-service) when other clients should
receive the same observed events.
