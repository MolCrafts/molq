"""Request values keep their meaning on the way to JSON, or are refused by name."""

import asyncio
import copy
import pickle
from pathlib import PurePosixPath

import pytest

from molq import (
    AsyncMolq,
    CondaEnvironment,
    Execution,
    ExecutionUnit,
    JobSpec,
    Molq,
    MolqError,
    Mount,
    Path,
    Resources,
    submit,
)
from molq.domain import wire_value


def test_paths_and_nested_values_are_converted_everywhere():
    unit = ExecutionUnit.argv(
        "main", ["cat", PurePosixPath("/data/in")], cwd=Path("hpc:/scratch/run")
    )
    wire = JobSpec(Execution((unit,), cwd=PurePosixPath("/work"))).to_wire()
    assert wire["execution"]["cwd"] == "/work"
    assert wire["execution"]["units"] == [
        {
            "id": "main",
            "command": {"kind": "argv", "argv": ["cat", "/data/in"]},
            "cwd": "/scratch/run",
        }
    ]
    assert wire_value({"a": (Resources(nodes=1), Mount("/a", "/b"))}) == {
        "a": [{"nodes": 1}, {"source": "/a", "target": "/b"}]
    }


def test_none_is_left_out_of_a_constructor_and_kept_in_a_mapping():
    unit = ExecutionUnit.argv("main", ["true"], env={"A": None})
    assert unit.to_wire()["env"] == {"A": None}
    assert "cwd" not in unit.to_wire()


def test_a_value_without_a_json_form_is_named():
    spec = JobSpec.argv(["echo", object()])
    with pytest.raises(MolqError) as caught:
        spec.to_wire()
    assert caught.value.kind == "INVALID_INPUT"
    assert caught.value.context == {
        "field": "JobSpec.execution.units[0].command.argv[1]",
        "type": "object",
    }


@pytest.mark.parametrize("command", ["echo hi", b"echo hi"])
def test_a_command_line_is_no_argument_list(command):
    for construct in (JobSpec.argv, lambda argv: ExecutionUnit.argv("main", argv)):
        with pytest.raises(MolqError) as caught:
            construct(command)
        assert caught.value.kind == "INVALID_INPUT"


def test_null_reaches_the_runtime_through_rpc(tmp_path):
    with Molq(registry=tmp_path / "registry.db") as mq:
        mq.rpc("config.set", key="gpu_budget", value=1)
        mq.rpc("config.set", key="gpu_budget", value=None)
        assert mq.rpc("config.get", key="gpu_budget")["value"] is None
        hpc = mq.clusters.register(name="hpc", scheduler="slurm")
        spec = JobSpec(Execution((ExecutionUnit.argv("m", ["true"], env={"A": None}),)))
        with pytest.raises(MolqError) as caught:
            hpc.validate(spec)
        assert caught.value.kind == "INVALID_INPUT"


def test_a_binding_with_tuples_and_values_matches_what_is_registered(tmp_path):
    defaults = {"resources": Resources(nodes=1), "env": {"A": "1"}, "cwd": Path("/w")}
    for _ in range(2):
        submit(
            "hpc",
            "slurm",
            registry=tmp_path / "registry.db",
            defaults=defaults,
        ).close()


def test_a_path_of_another_cluster_is_refused(tmp_path):
    spec = JobSpec.argv(["cat", Path("other:/data")])
    with Molq(registry=tmp_path / "registry.db") as mq:
        hpc = mq.clusters.register(name="hpc", scheduler="slurm")
        for call in (hpc.validate, lambda s: hpc.submit(s, project_root="/p")):
            with pytest.raises(MolqError) as caught:
                call(spec)
            assert caught.value.context["cluster"] == "other"
        assert hpc.validate(JobSpec.argv(["cat", Path("hpc:/data")]))

    async def scenario():
        async with AsyncMolq(registry=tmp_path / "registry.db") as mq:
            with pytest.raises(MolqError) as caught:
                await mq.cluster("hpc").validate(spec)
            assert caught.value.context["cluster"] == "other"

    asyncio.run(scenario())


def test_an_environment_does_not_hide_the_cluster_of_a_path(tmp_path):
    environment = CondaEnvironment(name="md")
    spec = JobSpec.argv(["cat", Path("other:/data")], environment=environment)
    with Molq(registry=tmp_path / "registry.db") as mq:
        hpc = mq.clusters.register(name="hpc", scheduler="slurm")
        with pytest.raises(MolqError) as caught:
            hpc.validate(spec)
        assert caught.value.context["cluster"] == "other"
        own = JobSpec.argv(["cat", Path("hpc:/data")], environment=environment)
        argv = hpc.validate(own)["spec"]["execution"]["units"][0]["command"]["argv"]
        assert argv == environment.wrap(["cat", "/data"])


def test_a_transfer_between_registries_is_refused(tmp_path):
    with (
        Molq(registry=tmp_path / "one.db") as one,
        Molq(registry=tmp_path / "two.db") as two,
        Molq(registry=tmp_path / "one.db") as same,
    ):
        one._same_registry(same)
        for call in (
            lambda: one.cluster("a").transfer("/x", two.cluster("b"), "/y"),
            lambda: Path("a:/x", molq=one).transfer(
                Path("b:/y", molq=two), directory=False
            ),
        ):
            with pytest.raises(MolqError) as caught:
                call()
            assert caught.value.kind == "REGISTRY_MISMATCH"

    async def scenario():
        async with (
            AsyncMolq(registry=tmp_path / "one.db") as one,
            AsyncMolq(registry=tmp_path / "two.db") as two,
        ):
            with pytest.raises(MolqError) as caught:
                await one.cluster("a").transfer("/x", two.cluster("b"), "/y")
            assert caught.value.kind == "REGISTRY_MISMATCH"

    asyncio.run(scenario())


def test_errors_survive_pickle_and_copy():
    error = MolqError("CONFLICT", "Taken", outcome="unknown", kind_of="lock")
    for again in (pickle.loads(pickle.dumps(error)), copy.copy(error)):
        assert type(again) is MolqError
        assert again.to_wire() == error.to_wire()
