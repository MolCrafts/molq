# GPUs and NVIDIA MPS

Request accelerators as allocation resources. Your target program owns GPU use.

## GPU allocation

```python
from molq import Accelerator, Resources

gpu_resources = Resources(
    nodes=1,
    tasks=1,
    cpus_per_task=4,
    accelerators=(Accelerator(kind="gpu", quantity=1, scope="per_node"),),
)
```

Slurm supports per-node or total GPU requests. OpenPBS supports per-node GPUs.
A model selector requires an exact native mapping; see [scheduler limits](schedulers.md#scheduler-mappings).

## MPS allocation

```python
mps_resources = Resources(
    nodes=1,
    tasks=1,
    cpus_per_task=2,
    accelerators=(Accelerator(kind="nvidia_mps", quantity=20, scope="per_node"),),
)
```

Slurm renders this as `--gres=mps:20`. The quantity uses the site's configured
MPS resource units. The scheduler must advertise that resource.

molq does not start an MPS daemon or replace a rejected MPS request with a whole
GPU allocation. Put any site-required MPS setup and cleanup in your payload.
The [MPS example](https://github.com/MolCrafts/molq/blob/master/examples/10_nvidia_mps.py)
shows an explicit payload.

## GPU watchdog

A GPU watchdog samples utilization beside your commands and judges sustained
idleness. Use it to find jobs that hold a GPU without using it.

```python
from molq import GPUWatchdog, JobSpec, Watchdog

spec = JobSpec.argv(
    ["python", "train.py"],
    resources=gpu_resources,
    watchdog=Watchdog(GPUWatchdog(idle_seconds=1800, action="record")),
)
```

On the command line, add `--gpu-watchdog '{}'` in argv mode, or put the object
at `execution.watchdog.gpu` in a `--spec`.

| Field | Default | Meaning |
|---|---|---|
| `interval_seconds` | 30 | Seconds between samples |
| `grace_seconds` | 600 | Startup seconds never judged idle |
| `idle_below_percent` | 5 | A sample is idle when every GPU is below this utilization |
| `idle_seconds` | 1800 | Sustained idle seconds before the judgement; at least the interval |
| `action` | `record` | `record` only records the judgement; `terminate` also stops the job |

Preview shows the defaults filled in. The sampler is part of the generated
batch script: it calls `nvidia-smi` on the first node of the allocation and
ends with the job. It samples the devices in `CUDA_VISIBLE_DEVICES`, which
Slurm, PBS and LSF set for the allocation; without that variable it samples
every GPU `nvidia-smi` lists, and the verdict says `"devices": "all"`.
molq assumes the scheduler's `CUDA_VISIBLE_DEVICES` names the same devices as
`nvidia-smi -i`. Check this on a new site with `record` before you rely on
`terminate`.

The job's run directory gets two files. Read them like logs:

```sh
molq job logs --ref @ref.json --stream watchdog   # JSON verdict
molq job logs --ref @ref.json --stream gpu        # tab-separated samples
```

The verdict is one of:

- `running`: the job is still running and has not been judged idle;
- `not_idle`: the job ended without an idle judgement;
- `idle`: the job was judged idle under `record`;
- `terminated`: the job was judged idle and stopped under `terminate`;
- `unavailable`: sampling failed; `reason` says why.

`idle_at` records when the idle judgement was made. A failed sample stops the
watchdog and leaves the job running. `terminate` sends `TERM` to the batch
script's process group. The scheduler then reports the job's state, such as
cancelled, failed or exit code 143. If the batch script does not lead its
process group, the verdict stays `idle` and `reason` says the job could not be
terminated. molq never resubmits a terminated job.

The watchdog samples only the first node, so validation rejects more than one
node. Slurm also requires an explicit `nodes: 1`, because without `--nodes` it
may spread tasks over several nodes. `terminate` requires a `gpu` accelerator
request, so the job is judged only on GPUs the allocation owns. It is rejected
with `nvidia_mps`, because a shared GPU's utilization includes other clients.
At run time, `terminate` without `CUDA_VISIBLE_DEVICES` reports `unavailable`
and leaves the job running. `record` works without a GPU request, with MPS and
on Shell targets. The files exist only for submissions with a project root.
