# Follow jobs

Read one job or query saved references together:

```python
import json

result = job.status()
print(json.dumps(result["snapshots"][0]["state"], ensure_ascii=False))
result = mq.jobs([item.ref for item in jobs]).status()
```

## Read a result

| Field | Meaning |
|---|---|
| `snapshots` | State and evidence for each allocation |
| `coverage.complete` | Whether the requested scope was fully observed |
| `completion.all_confirmed_terminal` | Whether every allocation has confirmed terminal evidence |
| `completion.successful` | `true` for confirmed success, `false` for confirmed failure, otherwise `null` |

States are `queued`, `running`, `succeeded`, `failed`, `cancelled`, `timed_out`,
and `unknown`. Queue absence alone does not confirm completion. Inspect coverage
and freshness before treating a result as complete.

Choose freshness with `job.status(consistency=...)`:

| Mode | Behavior |
|---|---|
| `live` | Query the target now; the default |
| `bounded` | Reuse observations no older than `max_age` seconds |
| `cached` | Read available cached evidence without a native query |

`observed_at` of a snapshot is the time of its observation. A failed sample does not turn a job into a
failed or terminal allocation.

## Wait and cancel

```python
import json

result = job.wait(timeout=600, interval=2)
if result["completion"]["successful"]:
    print(json.dumps(job.logs(), ensure_ascii=False))
```

Python wait durations are seconds. Waiting ends when all references have confirmed
terminal evidence; check `successful` separately. A wait timeout or client exit
leaves the job running. Cancellation acceptance also needs a later status query
to confirm its final state.

If the machine of a job with [an image of its own](jobs.md#an-image-of-its-own)
does not answer, cancelling the job ends it and closes that machine; its results
are lost. Cancelling a submission whose outcome is still unknown after 15 minutes
gives up on it: its place is free, but the scheduler may still run it.

## Queue and history

```python
from molq import submit

hpc = submit("hpc")
queue = hpc.list(states=["running"], name="simulation")

# Slurm: terminal records for the target login user, including non-molq jobs.
# With a lifecycle or a scheduler program: what molq submitted.
history = hpc.history(states=["failed"], limit=100)

# All schedulers: retained evidence for specific saved references.
records = hpc.history(refs=[job.ref])
```

A list contains the jobs of the machines that answered. `coverage.errors` names
what did not answer; check it before you take a missing job for a finished one.

Read a long list in pages; without `limit`, a list that is too large for one answer
fails with `PARTIAL_FAILURE`. A page can be shorter than `limit`. `next_after` is `null` on
the last one:

```python
page = hpc.list(limit=200)
while page["next_after"]:
    page = hpc.list(limit=200, after=page["next_after"])
```

Range discovery is available on Slurm, where `query.source` is `accounting`, and
on clusters with a [lifecycle](schedulers.md#open-and-close-the-machine) or a
[scheduler program](programs.md#scheduler), where it is `registry`: these have no
accounting that molq can read, so it answers from its own records, which go
[3 days](configuration.md#what-is-kept-and-for-how-long) after the end of a job. An
older `since` is reported in `coverage.errors`. The default window is the last
24 hours. Set `since` and `until` to RFC3339 timestamps with a timezone; results
filter completion time in `[since, until)`. Limits are 1–1024, default 100.
Ref mode cannot be combined with range filters.

Otherwise history retention belongs to the scheduler. If coverage is incomplete, narrow
the window or inspect its errors. An empty result does not prove that no older
job failed.

## Changes and events

```python
import json

first = hpc.observe()
next_sample = hpc.observe(cursor=first["cursor"])
print(json.dumps(next_sample["changes"], ensure_ascii=False))
```

The first sample establishes a baseline. An expired cursor or service restart
returns `resync` and a new baseline, without inventing completion events.
Use history explicitly to inspect earlier completions. Always
pass the newest cursor, and ask again while `changes` is not empty: many changes come
in parts. If an answer got lost, the old cursor returns it again. With
`observe(cursor=..., changes_only=True)` the answer has the changes, and `snapshots`
is empty.

For continuous output and notifications, use [molq watch](plugins.md). Share one
[service endpoint](configuration.md#shared-service) when clients need the same
cache and cursors. Event subscriptions passively deliver changes already observed;
a watcher or other client must perform the observations.
