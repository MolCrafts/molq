# Programs of your site

molq reaches hosts over SSH, knows Shell, Slurm, PBS and LSF, and needs nothing
else for them. Where your site works differently, a cluster definition names a
program instead. There are four places for one, and they do not know each other:

| In the definition | What it does | Built in |
|---|---|---|
| `transport` | Runs a command on the target; rsync copies files through it | `local`, `ssh` |
| `scheduler` | Submits, finds and cancels jobs | `shell`, `slurm`, `pbs`, `lsf` |
| `lifecycle` | Opens and closes the machine | none |
| `image` | Makes container images | none |

Each is `{"command": ["/path/to/program", ...], "config": {...}}`. molq starts the
command without a shell and passes `config` on unread. Keep secrets out of it:
name a file or an environment variable that holds them. Everything else stays
molq's: job descriptions, the queue, budgets, scripts, output, records and their
cleanup. A program may move to another path; another `config` of a transport or
scheduler is another destination and needs a new cluster.

## Transport

A transport program is used like `ssh`:

```text
<command> <settings> target <words...>
```

It connects, joins the words with spaces, and has a shell on the target run them,
with its own stdin, stdout, stderr and exit code. 255 means that it could not
connect. `<settings>` is one JSON object with `config` and, for a cluster with a
lifecycle, the `connection` that the lifecycle reported. This one runs jobs in
containers of a local Docker:

```sh
#!/bin/sh
name=$(printf '%s' "$1" | jq -r .connection.name)
shift 2
exec docker exec -i "$name" sh -c "$*"
```

## Scheduler

Override five methods. molq writes the job script, creates the run directory and
runs the commands you ask for on the target, whatever the transport is:

```python
from molq import MolqError
from molq.scheduler import Scheduler, main

# Submits only a whole script: a connection that breaks off also ends stdin.
SUBMIT = """
script=$(mktemp) && trap 'rm -f "$script"' EXIT && cat > "$script" || exit
[ $(wc -c < "$script") -eq "$2" ] || { echo "the script is cut off" >&2; exit 1; }
mysubmit --label "$1" "$script"
"""


class MySystem(Scheduler):
    def validate(self, spec):  # refuse what you cannot represent
        if spec.get("resources", {}).get("accelerators"):
            raise MolqError("SCHEDULER_UNSUPPORTED", "No GPUs here")

    def submit(self, spec, directory, script):
        size = str(len(script.encode()))
        done = self.run(["sh", "-c", SUBMIT, "sh", directory, size], input=script)
        if done.returncode:
            raise MolqError("SUBMISSION_REJECTED", done.stderr)
        return {"native_id": done.stdout.strip(), "state": "queued"}

    def recover(self, directory, native_id, name, since):  # a job, or None
        ...

    def query(self, ids):  # one job for each known ID
        ...

    def cancel(self, id, incarnation):
        ...


if __name__ == "__main__":
    main(MySystem)
```

Do not pipe `input` straight into a submit command. When the connection breaks
off, the command sees the end of its input as usual and may accept half a script,
which then "succeeds" without having done the work. Compare the size first, as
above.

A MolqError from `submit` means that there is no job. After anything else molq
does not submit again but asks `recover`, so mark the job with its `directory`.
Answer `None` only when the batch system itself says that it has no such job, and
raise an error when you cannot tell: after 15 minutes `None` ends the search. An
optional `failure_reason` is one of `out_of_memory`, `node_failure`, `preempted`,
`timeout`, `cancelled`, `boot_failure`, `deadline` and `failed`.
Such a cluster lists only the jobs that molq submitted, and has no arrays and no
requeue.

In another language: molq runs `<command> validate|submit|recover|query|cancel`
and writes one line of JSON with the arguments and `config`. The program answers
with lines of `{"run": {"argv": [...], "input": "..."}}`, each answered by
`{"returncode", "stdout", "stderr"}`, and at last `{"result": {"jobs": [...]}}` or
`{"error": {...}}`. `SchedulerMessage` in `molq discover` is the exact form.

## Lifecycle

See [Open and close the machine](schedulers.md#open-and-close-the-machine). A
program of any kind that prints one answer prints nothing else on stdout. When the
answer of a lifecycle program is missing or malformed, molq asks again.

## Image

`molq image` runs this program on the computer where you type it:

```sh
molq image plan gpu-box --profile @profile.json     # builds nothing
molq image build gpu-box --profile @profile.json
molq image resolve gpu-box registry.site/me/task:3  # the digest of a tag
```

In Python, override `plan`, `build` and, if you can, `resolve` of
`molq.image.ImageBuilder`. The profile is yours to define. The result must name
its image by digest, `repo@sha256:...` or `repo:tag@sha256:...`, and is what a
job writes into [`container.image`](jobs.md#an-image-of-its-own).

::: molq.scheduler

::: molq.lifecycle

::: molq.image
