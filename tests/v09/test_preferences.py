"""Preference handles map keyword values onto their RPC params.

Layering, matching and validation are serve behavior, tested in Go.
"""

import asyncio
from pathlib import PurePosixPath

import pytest

from molq import AsyncMolq, JobSpec, Molq, MolqError, Resources, Scheduling


def test_preference_handles_map_onto_rpc(tmp_path):
    with Molq(registry=tmp_path / "registry.db", config=tmp_path / "config.json") as mq:
        hpc = mq.clusters.register(name="hpc", scheduler="slurm")
        mq.presets.set(
            "gpu",
            scheduling=Scheduling(partition="gpu"),
            resources=Resources(tasks=2),
            env={"OMP_NUM_THREADS": "1"},
            note="faster",
            cluster="hpc",
        )
        assert mq.presets.get("gpu") == {
            "scheduling": {"partition": "gpu"},
            "resources": {"tasks": 2},
            "env": {"OMP_NUM_THREADS": "1"},
            "note": "faster",
            "cluster": hpc.definition()["id"],
        }
        assert mq.presets.get("missing") is None
        assert [item["key"] for item in mq.presets.list()] == ["gpu"]

        project = PurePosixPath(tmp_path.resolve())
        binding = hpc.projects.set(project, scheduling=Scheduling(account="chem"))
        assert binding["path"] == str(project)
        assert binding["defaults"] == {"scheduling": {"account": "chem"}}
        assert len(hpc.projects.list()) == 1

        spec = JobSpec.argv(["true"])
        assert hpc.validate(spec, presets=["gpu"])["applied"]["presets"] == ["gpu"]
        preview = hpc.preview(spec, project_root=project, presets=["gpu"])
        assert preview["applied"] == {"project": str(project), "presets": ["gpu"]}

        assert mq.presets.remove("gpu") == {"key": "gpu", "removed": True}
        assert hpc.projects.remove(project)["removed"] is True


def test_queue_wait_reaches_the_scheduler(tmp_path):
    with Molq(registry=tmp_path / "registry.db") as mq:
        local = mq.clusters.register(name="local", scheduler="shell")
        with pytest.raises(MolqError) as error:
            local.queue_wait(since="2026-01-01T00:00:00Z")
        assert error.value.kind == "SCHEDULER_UNSUPPORTED"


def test_async_preference_handles(tmp_path):
    async def scenario():
        async with AsyncMolq(
            registry=tmp_path / "registry.db", config=tmp_path / "config.json"
        ) as mq:
            hpc = await mq.clusters.register(name="hpc", scheduler="slurm")
            await mq.presets.set("long", scheduling=Scheduling(qos="long"))
            assert (await mq.presets.get("long")) == {"scheduling": {"qos": "long"}}
            await hpc.projects.set("/home/me/proj", scheduling=Scheduling(account="a"))
            assert len(await hpc.projects.list()) == 1
            checked = await hpc.validate(JobSpec.argv(["true"]), presets=["long"])
            assert checked["applied"]["presets"] == ["long"]

    asyncio.run(scenario())
