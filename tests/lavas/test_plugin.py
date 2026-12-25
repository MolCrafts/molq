"""LavasPlugin against a fake Lavas API. Fixtures do not prove real Lavas works."""

from __future__ import annotations

import io
import json
import os
import sqlite3
import tarfile
import threading
from datetime import UTC, datetime
from pathlib import Path

import pytest
from fake_lavas import KEY

from molq.errors import MolqError
from molq.lavas import request as wire
from molq.lavas import staging
from molq.lavas.config import LavasConfig
from molq.lavas.plugin import LavasPlugin
from molq.scheduler_plugin import OutcomeUnknown

IMAGE = "harbor.will/wise/compute@sha256:" + "c" * 64
RUN = "0123456789abcdef0123456789abcdef"
SCRIPT = "molq_unit_0() (\n'python' '-V'\n)\nmolq_unit_0\nexit \"$?\"\n"


def spec(resources=None, scheduling=None, **execution):
    return {
        "resources": resources
        or {"tasks": 2, "cpus_per_task": 3, "memory_bytes": "4000000000"},
        "scheduling": scheduling or {},
        "execution": {
            "units": [
                {"id": "main", "command": {"kind": "argv", "argv": ["python", "-V"]}}
            ],
            "plan": {"kind": "unit", "ref": "main"},
            "env": {},
            "container": {"image": IMAGE, "env": {"OMP_NUM_THREADS": "4"}},
            **execution,
        },
    }


def where(lavas, run=RUN):
    project = f"{lavas.shared}/project"
    return project, f"{project}/.molq/jobs/{run}"


def actions(lavas):
    return [r["body"]["Action"] for r in lavas.requests if r["path"] == "/dynamic"]


def finish(lavas, plugin, code=0, files=None, stdout="hello\n"):
    """Submit, run the sandbox, and complete the job with ``code``."""
    project, directory = where(lavas)
    lavas.outcome = (code, files or {}, stdout)
    job = plugin.submit(spec(), directory, SCRIPT, "rk")
    lavas.run(job["native_id"])
    return job, project, directory


def test_render_is_the_exact_submitted_request(lavas):
    plugin = LavasPlugin(lavas.config)
    project, directory = where(lavas)
    template, sandbox = json.loads(plugin.render(spec(), directory, SCRIPT))
    assert template == {
        "Action": "CreateSandboxTemplate",
        "Name": f"molq-{RUN}",
        "Spec": {
            "Image": "harbor.will/wise/compute:ck-c",
            # 6 CPUs and 4 GB asked: sent as asked, memory rounded up to GiB.
            "Resources": {
                "Cpu": 6,
                "Memory": 4,
                "Gpu": 0,
                "ResourceGroup": "c9965-1t-base",
                "UserGroup": "molq-test",
            },
            "Env": {
                "MKL_NUM_THREADS": "1",
                "OMPI_ALLOW_RUN_AS_ROOT": "1",
                "OMPI_ALLOW_RUN_AS_ROOT_CONFIRM": "1",
                "OMP_NUM_THREADS": "4",  # the job's env wins over the defaults
                "OPENBLAS_NUM_THREADS": "1",
            },
            "Storage": {"ExcludeMountPaths": lavas.config["exclude_mount_paths"]},
            "Port": 0,
            "NetworkPolicy": "default",
        },
        "Replicas": 0,
        "IsPublic": False,
        "Description": "",
        "Labels": {
            "managed-by": "molq",
            "molq-run-id": RUN,
            "molq.image-digest": "c" * 63,
        },
        "PreemptionClass": "PREEMPTION_CLASS_PROTECTED",
    }
    assert sandbox == {
        "Action": "CreateAgentSandbox",
        "TemplateRef": f"molq-{RUN}",
        "TtlSeconds": 86400,  # seconds: one day
        "Labels": template["Labels"],
    }
    assert lavas.requests == [] and not os.path.exists(directory)
    job = plugin.submit(spec(), directory, SCRIPT, "pilot-key-1")
    sent = [r["body"] for r in lavas.requests if r["path"] == "/dynamic"]
    labels = {**template["Labels"], "molq-request-key": "pilot-key-1"}
    assert sent == [{**template, "Labels": labels}, {**sandbox, "Labels": labels}]
    assert KEY not in json.dumps(sent)
    assert job["state"] == "queued" and job["raw_state"] == "SANDBOX_STATE_PENDING"
    assert job["workdir"] == directory and job["stdout_path"] == f"{directory}/stdout"
    assert os.path.isdir(directory)  # results come back here


@pytest.mark.parametrize(
    ("resources", "cpu", "memory"),
    [
        ({"tasks": 100, "memory_bytes": str(100 * 1024**3)}, 100, 100),
        ({"tasks": 758, "memory_bytes": str(1400 * 1024**3)}, 758, 1400),
        ({"tasks": 1}, 1, None),
    ],
)
def test_sandbox_resource_policy(lavas, resources, cpu, memory):
    plugin = LavasPlugin(lavas.config)
    template, _ = json.loads(plugin.render(spec(resources), where(lavas)[1], SCRIPT))
    assert template["Spec"]["Resources"]["Cpu"] == cpu
    assert template["Spec"]["Resources"].get("Memory") == memory


@pytest.mark.parametrize("limit", [3600, 601, 200000])
def test_the_wire_lifetime_is_the_time_limit_in_seconds(lavas, limit):
    plugin = LavasPlugin(lavas.config)
    resources = {"tasks": 1, "time_limit_seconds": limit}
    _, sandbox = json.loads(plugin.render(spec(resources), where(lavas)[1], SCRIPT))
    assert sandbox["TtlSeconds"] == limit


@pytest.mark.parametrize(
    ("change", "kind"),
    [
        ({"resources": {"tasks": 1, "nodes": 2}}, "SCHEDULER_UNSUPPORTED"),
        (
            {"resources": {"tasks": 1, "time_limit_seconds": 600}},
            "SCHEDULER_UNSUPPORTED",
        ),
        ({"scheduling": {"qos": "a"}}, "SCHEDULER_UNSUPPORTED"),
        ({"container": None}, "SCHEDULER_UNSUPPORTED"),
        (
            {
                "resources": {
                    "tasks": 1,
                    "accelerators": [{"kind": "fpga", "quantity": 1}],
                }
            },
            "SCHEDULER_UNSUPPORTED",
        ),
    ],
)
def test_validate_rejects_unrepresentable_jobs(lavas, change, kind):
    job = spec(change.get("resources"), change.get("scheduling"))
    if "container" in change:
        job["execution"]["container"] = None
    with pytest.raises(MolqError) as caught:
        LavasPlugin(lavas.config).validate(job)
    assert caught.value.kind == kind


def test_a_job_picks_its_machine_and_gpus(lavas):
    resources = {
        "tasks": 1,
        "accelerators": [
            {"kind": "gpu", "quantity": 2, "per": "node", "model": "H100"}
        ],
    }
    plugin = LavasPlugin(lavas.config)
    template, _ = json.loads(
        plugin.render(
            spec(resources, {"partition": "h100-base"}), where(lavas)[1], SCRIPT
        )
    )
    assert template["Spec"]["Resources"]["Gpu"] == 2
    assert template["Spec"]["Resources"]["MachineTypes"] == ["H100"]
    assert template["Spec"]["Resources"]["ResourceGroup"] == "h100-base"


def test_the_account_is_the_user_group(lavas):
    plugin = LavasPlugin(lavas.config)
    for scheduling, group in [({}, "molq-test"), ({"account": "chem"}, "chem")]:
        job, directory = spec({"tasks": 1}, scheduling), where(lavas)[1]
        template, _ = json.loads(plugin.render(job, directory, SCRIPT))
        assert template["Spec"]["Resources"]["UserGroup"] == group


def test_images_resolve_to_a_harbor_tag(lavas):
    """Without an override, Harbor's tags of the digest choose the pulled tag."""
    plugin = LavasPlugin(lavas.config)
    repo = "harbor.will/wise/compute"
    image = f"{repo}@sha256:" + "e" * 64
    digest = "sha256:" + "e" * 64

    def chosen():
        template, _ = json.loads(
            plugin.render(spec(container={"image": image}), where(lavas)[1], SCRIPT)
        )
        return template["Spec"]["Image"]

    for tag, immutable in (("latest", False),):
        lavas.tag(repo, tag, digest, immutable)
    with pytest.raises(MolqError) as caught:
        chosen()  # only latest
    assert caught.value.kind == "SCHEDULER_UNSUPPORTED"
    assert "latest" in str(caught.value)
    lavas.tag(repo, "v1", digest)
    assert chosen() == f"{repo}:v1"  # any other tag, never latest
    lavas.tag(repo, "a-pinned", digest, immutable=True)
    assert chosen() == f"{repo}:a-pinned"  # Harbor-immutable first
    lavas.tag(repo, "mirror-" + "1" * 64, digest)
    assert chosen() == f"{repo}:mirror-" + "1" * 64  # willmat mirror tag
    lavas.tag(repo, "pipeline-0123456789abcdef", digest)
    assert chosen() == f"{repo}:pipeline-0123456789abcdef"  # preparer tag
    alias = image.replace("harbor.will/", "harbor.will.wq/")
    template, _ = json.loads(
        plugin.render(spec(container={"image": alias}), where(lavas)[1], SCRIPT)
    )
    assert template["Spec"]["Image"] == f"{repo}:pipeline-0123456789abcdef"
    assert template["Labels"]["molq.image-digest"] == "e" * 63


def test_images_without_a_usable_harbor_artifact_are_refused(lavas):
    plugin = LavasPlugin(lavas.config)
    missing = "harbor.will/wise/compute@sha256:" + "f" * 64
    lavas.untagged.add("sha256:" + "a" * 64)
    untagged = "harbor.will/wise/compute@sha256:" + "a" * 64
    elsewhere = "docker.io/library/python@sha256:" + "f" * 64
    for image in (missing, untagged):
        with pytest.raises(MolqError) as caught:
            plugin.render(spec(container={"image": image}), where(lavas)[1], SCRIPT)
        assert caught.value.kind == "SCHEDULER_UNSUPPORTED"
    with pytest.raises(MolqError) as caught:
        plugin.validate(spec(container={"image": elsewhere}))
    assert caught.value.kind == "SCHEDULER_UNSUPPORTED"
    assert "internal Harbor" in str(caught.value)
    # An explicit override is accepted from any registry and never looked up.
    overridden = LavasPlugin(
        {**lavas.config, "image_tags": {elsewhere: "docker.io/library/python:3.12"}}
    )
    template, _ = json.loads(
        overridden.render(spec(container={"image": elsewhere}), where(lavas)[1], SCRIPT)
    )
    assert template["Spec"]["Image"] == "docker.io/library/python:3.12"


def test_harbor_lookup_failure_is_unavailable(lavas):
    config = {**lavas.config, "harbor": {"api": "http://127.0.0.1:9"}}
    image = "harbor.will/wise/compute@sha256:" + "e" * 64
    with pytest.raises(MolqError) as caught:
        LavasPlugin(config).render(
            spec(container={"image": image}), where(lavas)[1], SCRIPT
        )
    assert caught.value.kind == "SCHEDULER_UNAVAILABLE"


def test_directory_must_be_a_run_dir_below_a_shared_root(lavas):
    plugin = LavasPlugin(lavas.config)
    for bad in (f"/elsewhere/p/.molq/jobs/{RUN}", f"{lavas.shared}/p/runs/{RUN}"):
        with pytest.raises(MolqError) as caught:
            plugin.render(spec(), bad, SCRIPT)
        assert caught.value.kind == "INVALID_INPUT"


@pytest.mark.parametrize("name", ["autodev-spin-cuda", "long-" * 20])
def test_a_job_keeps_the_name_it_was_submitted_with(lavas, name):
    plugin = LavasPlugin(lavas.config)
    project, directory = where(lavas)
    job = plugin.submit(spec(scheduling={"name": name}), directory, SCRIPT, None)
    sid = job["native_id"]
    assert plugin.query_many([sid], project)[sid]["name"] == name
    # The project holds the run directory; another project does not list the job.
    assert [(j["name"], j["workdir"]) for j in plugin.list_jobs(project)] == [
        (name, directory)
    ]
    assert plugin.list_jobs(project + "-other") == []
    assert [j["native_id"] for j in plugin.list_jobs(None)] == [sid]


def test_full_lifecycle_stages_in_and_out_and_cleans_up(lavas, tmp_path):
    plugin = LavasPlugin(lavas.config)
    project, directory = where(lavas)
    inputs = Path(lavas.shared) / "inputs"
    inputs.mkdir()
    (inputs / "x.dat").write_text("public input")
    mounts = [{"source": str(inputs), "target": "/inputs", "read_only": True}]
    lavas.outcome = (None, {"result.txt": "42\n", "sub/deep.txt": "d"}, "hello\n")
    job = plugin.submit(
        spec(container={"image": IMAGE, "mounts": mounts}), directory, SCRIPT, None
    )
    sid = job["native_id"]
    assert plugin.query_many([sid], project)[sid]["state"] == "queued"
    lavas.run(sid)
    started = plugin.query_many([sid], project)[sid]
    assert started["state"] == "running" and lavas.started == 1
    # Staged in: the run directory at its host path, the input at its target,
    # the runner in the control directory; the plugin's own files stay home.
    assert lavas.at(sid, directory).is_dir()
    assert lavas.at(sid, "/inputs/x.dat").read_text() == "public input"
    run_sh = lavas.at(sid, f"/var/tmp/molq-lavas/{RUN}/run.sh").read_text()
    assert "exec" not in run_sh.split("timeout", 1)[0] and "python -V" in run_sh
    assert "export OMPI_ALLOW_RUN_AS_ROOT=1" in run_sh
    assert not lavas.at(sid, f"{directory}/{staging.SUBMISSION}").exists()
    assert plugin.query_many([sid], project)[sid]["state"] == "running"
    assert lavas.started == 1  # a second query never starts the job again
    lavas.finish_job(sid, 0)
    done = plugin.query_many([sid], project)[sid]
    assert done["state"] == "succeeded" and done["exit_code"] == 0
    assert done["native_diagnostic"]["cleanup_verified"] is True
    assert (Path(directory) / "result.txt").read_text() == "42\n"
    assert (Path(directory) / "sub/deep.txt").read_text() == "d"
    assert (Path(directory) / "stdout").read_text() == "hello\n"
    assert lavas.sandboxes[sid]["Status"]["State"] == "SANDBOX_STATE_DELETED"
    assert f"molq-{RUN}" not in lavas.templates
    receipt = staging.read_receipt(directory)
    assert receipt["cleanup_verified"] is True and receipt["exit_code"] == 0
    # Idempotent: a repeated query (or a restarted plugin) reports the same
    # outcome from the receipt and changes nothing.
    sent = len(lavas.requests)
    again = LavasPlugin(lavas.config).query_many([sid], project)[sid]
    assert again["state"] == "succeeded" and again["exit_code"] == 0
    assert all(
        r["body"]["Action"] == "ListAgentSandboxes"
        for r in lavas.requests[sent:]
        if r["path"] == "/dynamic"
    )


def test_finished_run_stays_observable_after_lavas_forgets_it(lavas):
    plugin = LavasPlugin(lavas.config)
    job, project, directory = finish(lavas, plugin, code=2)
    sid = job["native_id"]
    plugin.query_many([sid], project)
    lavas.undeletable.add(sid)
    assert plugin.query_many([sid], project)[sid]["state"] == "unknown"
    # The sandbox vanishes (as deleted sandboxes do on Lavas) while the
    # receipt still says cleanup is unverified, and a template is left over:
    # the next query re-runs the cleanup and then reports the outcome.
    lavas.undeletable.clear()
    lavas.sandboxes[sid]["Status"]["State"] = "SANDBOX_STATE_DELETED"
    lavas.templates[f"molq-{RUN}"] = {"Name": f"molq-{RUN}"}
    restarted = LavasPlugin(lavas.config)
    done = restarted.query_many([sid], project)[sid]
    assert done["state"] == "failed" and done["exit_code"] == 2
    assert f"molq-{RUN}" not in lavas.templates
    again = restarted.query_many([sid], project)[sid]
    assert again["state"] == "failed" and again["exit_code"] == 2
    assert again["native_diagnostic"]["State"] == "SANDBOX_STATE_DELETED"
    assert plugin.cancel({**job, "workdir": directory}) == {
        "outcome": "already_terminal"
    }


def test_cleanup_order_is_owner_check_delete_then_verify(lavas):
    plugin = LavasPlugin(lavas.config)
    job, project, _ = finish(lavas, plugin)
    sid = job["native_id"]
    plugin.query_many([sid], project)  # starts and the job ends at once
    lavas.requests.clear()
    plugin.query_many([sid], project)
    paths = [
        r["body"]["Action"] if r["path"] == "/dynamic" else r["path"].rsplit("/", 1)[-1]
        for r in lavas.requests
        if not r["path"].endswith(("v2",)) and "download" not in r["path"]
    ]
    verify = paths.index("verify")
    assert paths[verify:] == [
        "verify",
        "ListAgentSandboxes",
        "DeleteAgentSandbox",
        "DeleteSandboxTemplate",
        "ListAgentSandboxes",
        "GetSandboxTemplate",
    ]


@pytest.mark.parametrize(
    ("code", "timeout", "state", "reason"),
    [(3, False, "failed", "failed"), (124, True, "timed_out", "timeout")],
)
def test_exit_codes_and_timeouts(lavas, code, timeout, state, reason):
    plugin = LavasPlugin(lavas.config)
    job, project, _ = finish(lavas, plugin, code=None)
    sid = job["native_id"]
    plugin.query_many([sid], project)
    lavas.finish_job(sid, code, timed_out=timeout)
    done = plugin.query_many([sid], project)[sid]
    assert done["state"] == state and done["exit_code"] == code
    assert done["failure_reason"] == reason


def test_lost_runner_is_a_failure_with_results_kept(lavas):
    plugin = LavasPlugin(lavas.config)
    job, project, directory = finish(lavas, plugin, code=None, files={"part.txt": "p"})
    sid = job["native_id"]
    plugin.query_many([sid], project)
    lavas.at(sid, f"/var/tmp/molq-lavas/{RUN}/pid").write_text("lost")
    done = plugin.query_many([sid], project)[sid]
    assert done["state"] == "failed" and done["exit_code"] is None
    assert (Path(directory) / "part.txt").read_text() == "p"


def test_guard_failure_never_starts_the_job(lavas):
    plugin = LavasPlugin(lavas.config)
    lavas.visible.add(lavas.shared)
    job, project, directory = finish(lavas, plugin)
    sid = job["native_id"]
    done = plugin.query_many([sid], project)[sid]
    assert lavas.started == 0
    assert done["state"] == "failed"
    assert "shared storage is visible" in done["native_diagnostic"]["error"]
    assert lavas.sandboxes[sid]["Status"]["State"] == "SANDBOX_STATE_DELETED"
    assert not lavas.at(sid, directory).exists()  # nothing was unpacked


def _archive(*members):
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        for info, data in members:
            tar.addfile(info, io.BytesIO(data) if data is not None else None)
    return buffer.getvalue()


def _member(name, kind=tarfile.REGTYPE, data=b"x", link=""):
    info = tarfile.TarInfo(name)
    info.type = kind
    info.size = len(data) if kind == tarfile.REGTYPE else 0
    info.linkname = link
    return info, data if kind == tarfile.REGTYPE else None


@pytest.mark.parametrize(
    "members",
    [
        [_member("../escape.txt")],
        [_member("/etc/evil")],
        [_member("./link", tarfile.SYMTYPE, link="/etc/passwd")],
        [_member("./link", tarfile.SYMTYPE, link="../../outside")],
        [_member("./dev", tarfile.CHRTYPE)],
        [_member("./fifo", tarfile.FIFOTYPE)],
    ],
)
def test_unsafe_archives_are_refused(lavas, members):
    plugin = LavasPlugin(lavas.config)
    job, project, directory = finish(lavas, plugin)
    sid = job["native_id"]
    plugin.query_many([sid], project)
    lavas.tamper = _archive(_member("./good.txt"), *members)
    done = plugin.query_many([sid], project)[sid]
    assert done["state"] == "failed"
    assert "stage-out refused" in done["native_diagnostic"]["error"]
    assert not (Path(directory) / "good.txt").exists()  # nothing partial lands
    assert not (Path(directory).parent.parent / "escape.txt").exists()
    assert done["native_diagnostic"]["cleanup_verified"] is True


def test_output_size_limit(lavas):
    plugin = LavasPlugin({**lavas.config, "max_output_bytes": 10})
    job, project, directory = finish(lavas, plugin, files={"big.txt": "y" * 1000})
    sid = job["native_id"]
    plugin.query_many([sid], project)
    done = plugin.query_many([sid], project)[sid]
    assert done["state"] == "failed" and "max_output_bytes" in json.dumps(done)
    assert not (Path(directory) / "big.txt").exists()


def test_large_transfers_are_chunked(lavas):
    plugin = LavasPlugin(lavas.config)
    project, directory = where(lavas)
    os.makedirs(directory)
    (Path(directory) / "seed.bin").write_bytes(os.urandom(5000))
    lavas.outcome = (0, {"out.txt": "z" * 3000}, "")
    job = plugin.submit(spec(), directory, SCRIPT, None)
    sid = job["native_id"]
    lavas.run(sid)
    env = lavas.sandboxes[sid]["Status"]["ResolvedSpec"]["Env"]
    env.update(
        AGENT_SANDBOX_MAX_UPLOAD_BYTES="2048", AGENT_SANDBOX_MAX_DOWNLOAD_BYTES="2048"
    )
    plugin.query_many([sid], project)
    uploads = [r for r in lavas.requests if r["path"].endswith("/upload")]
    assert len(uploads) > 1
    assert lavas.at(sid, f"{directory}/seed.bin").stat().st_size == 5000
    lavas.split_above = 100
    done = plugin.query_many([sid], project)[sid]
    assert done["state"] == "succeeded"
    downloads = [r for r in lavas.requests if "/download/" in r["path"]]
    assert len(downloads) > 1 and all(".part" in r["path"] for r in downloads)
    assert (Path(directory) / "out.txt").read_text() == "z" * 3000
    assert (Path(directory) / "seed.bin").stat().st_size == 5000


def test_unverified_cleanup_is_never_finished(lavas):
    plugin = LavasPlugin(lavas.config)
    job, project, directory = finish(lavas, plugin)
    sid = job["native_id"]
    lavas.undeletable.add(sid)
    plugin.query_many([sid], project)
    pending = plugin.query_many([sid], project)[sid]
    assert pending["state"] == "unknown"
    assert pending["native_diagnostic"]["cleanup_verified"] is False
    assert pending["native_diagnostic"]["remaining_sandboxes"] == [sid]
    assert pending["native_diagnostic"]["outcome"] == "succeeded"
    assert staging.read_receipt(directory)["cleanup_verified"] is False
    lavas.undeletable.clear()
    done = plugin.query_many([sid], project)[sid]  # reconciled on the next query
    assert done["state"] == "succeeded" and done["exit_code"] == 0


def test_owner_mismatch_deletes_nothing(lavas):
    plugin = LavasPlugin(lavas.config)
    job, project, _ = finish(lavas, plugin)
    sid = job["native_id"]
    plugin.query_many([sid], project)
    lavas.username = "someone-else"
    pending = plugin.query_many([sid], project)[sid]
    assert pending["state"] == "unknown"
    assert pending["native_diagnostic"]["actual"] == "someone-else"
    assert "DeleteAgentSandbox" not in actions(lavas)
    with pytest.raises(MolqError) as caught:
        plugin.cancel(job)
    assert caught.value.kind == "PERMISSION_DENIED"
    with pytest.raises(MolqError) as caught:
        plugin.submit(spec(), where(lavas, "f" * 32)[1], SCRIPT, None)
    assert caught.value.kind == "PERMISSION_DENIED"
    assert "CreateSandboxTemplate" not in actions(lavas)[2:]


def test_cancel_is_a_verified_delete(lavas):
    plugin = LavasPlugin(lavas.config)
    job, project, directory = finish(lavas, plugin, code=None)
    sid = job["native_id"]
    plugin.query_many([sid], project)
    running = plugin.query_many([sid], project)[sid]
    assert plugin.cancel(running) == {"outcome": "accepted"}
    assert lavas.sandboxes[sid]["Status"]["State"] == "SANDBOX_STATE_DELETED"
    assert f"molq-{RUN}" not in lavas.templates
    done = plugin.query_many([sid], project)[sid]
    assert done["state"] == "cancelled" and done["failure_reason"] == "cancelled"
    assert plugin.cancel(done) == {"outcome": "already_terminal"}


def test_cancel_with_unverified_cleanup_is_unknown(lavas):
    plugin = LavasPlugin(lavas.config)
    job, project, _ = finish(lavas, plugin, code=None)
    sid = job["native_id"]
    running = plugin.query_many([sid], project)[sid]
    lavas.undeletable.add(sid)
    with pytest.raises(OutcomeUnknown):
        plugin.cancel(running)
    lavas.undeletable.clear()
    assert plugin.cancel(running) == {"outcome": "accepted"}


def test_concurrent_query_does_not_duplicate_work(lavas):
    plugin = LavasPlugin(lavas.config)
    job, project, _ = finish(lavas, plugin)
    sid = job["native_id"]
    with plugin.sandboxes.lock(RUN):
        result: dict = {}
        worker = threading.Thread(
            target=lambda: result.update(plugin.query_many([sid], project))
        )
        worker.start()
        worker.join()
    assert result[sid]["state"] == "running"
    assert result[sid]["native_diagnostic"]["phase"] == "busy"
    assert lavas.started == 0


def test_restart_recovery_and_request_key_reconciliation(lavas):
    project, directory = where(lavas)
    lavas.mode = None
    plugin = LavasPlugin(lavas.config)
    job = plugin.submit(spec(), directory, SCRIPT, "k" * 100)
    since = datetime(2026, 1, 1, tzinfo=UTC)
    fresh = LavasPlugin(lavas.config)  # a restarted plugin process
    found = fresh.recover_submission(directory, since, None, None, None, "k" * 100)
    assert found["native_id"] == job["native_id"]
    label = lavas.sandboxes[job["native_id"]]["Labels"]["molq-request-key"]
    assert label == wire.label_value("k" * 100) and label.startswith("sha256-")
    assert fresh.recover_submission(
        directory, since, job["native_id"], None, None, None
    )
    with pytest.raises(OutcomeUnknown):
        fresh.recover_submission(directory, since, None, None, None, "other-key")
    with pytest.raises(OutcomeUnknown):
        fresh.recover_submission(
            where(lavas, "f" * 32)[1], since, None, None, None, None
        )
    lavas.run(job["native_id"])
    assert (
        fresh.query_many([job["native_id"]], project)[job["native_id"]]["state"]
        == "running"
    )


def test_lost_create_response_is_unknown_then_recovered(lavas):
    plugin = LavasPlugin(lavas.config)
    _, directory = where(lavas)
    lavas.mode = None
    original = lavas.handle

    def drop_create(method, path, body):
        if (body or {}).get("Action") == "CreateAgentSandbox":
            lavas.mode = "drop"
        return original(method, path, body)

    lavas.handle = drop_create
    with pytest.raises(OutcomeUnknown):
        plugin.submit(spec(), directory, SCRIPT, "rk")
    lavas.handle = original
    since = datetime(2026, 1, 1, tzinfo=UTC)
    found = plugin.recover_submission(directory, since, None, None, None, "rk")
    assert found["state"] == "queued"


def test_query_without_project_root_never_finishes(lavas):
    plugin = LavasPlugin(lavas.config)
    job, _, _ = finish(lavas, plugin)
    sid = job["native_id"]
    observed = plugin.query_many([sid], None)[sid]
    assert observed["state"] == "running" and lavas.started == 0
    assert plugin.query_many(["agent-sandbox-absent"], None) == {}


def test_expired_sandbox_is_timed_out_after_cleanup(lavas):
    plugin = LavasPlugin(lavas.config)
    job, project, _ = finish(lavas, plugin)
    sid = job["native_id"]
    lavas.sandboxes[sid]["Status"]["State"] = "SANDBOX_STATE_EXPIRED"
    done = plugin.query_many([sid], project)[sid]
    assert done["state"] == "timed_out"
    assert f"molq-{RUN}" not in lavas.templates


def test_list_jobs_shows_live_molq_sandboxes(lavas):
    plugin = LavasPlugin(lavas.config)
    job, _, _ = finish(lavas, plugin)
    assert [j["native_id"] for j in plugin.list_jobs(None)] == [job["native_id"]]


@pytest.mark.parametrize("status", [408, 409, 425, 429, 404, 500, 503])
def test_unproven_http_failures_are_unknown(lavas, status):
    lavas.mode = f"status{status}"
    with pytest.raises(OutcomeUnknown):
        LavasPlugin(lavas.config).submit(spec(), where(lavas)[1], SCRIPT, None)


@pytest.mark.parametrize("status", [400, 401, 403, 422])
def test_refusal_statuses_are_not_applied(lavas, status):
    lavas.mode = f"status{status}"
    with pytest.raises(MolqError) as caught:
        LavasPlugin(lavas.config).submit(spec(), where(lavas)[1], SCRIPT, None)
    assert caught.value.kind == "SUBMISSION_REJECTED"
    assert caught.value.outcome == "not_applied"


def test_submit_return_codes_map_to_outcomes(lavas):
    plugin = LavasPlugin(lavas.config)
    lavas.mode = "ret20001"
    with pytest.raises(MolqError) as caught:
        plugin.submit(spec(), where(lavas)[1], SCRIPT, None)
    assert caught.value.kind == "SUBMISSION_REJECTED"
    assert caught.value.context == {
        "ret_code": 20001,
        "msg": "INVALID_PARAMS",
        "req_uuid": "r2",
    }
    lavas.mode = "ret20003"
    with pytest.raises(OutcomeUnknown) as unknown:
        plugin.submit(spec(), where(lavas, "e" * 32)[1], SCRIPT, None)
    assert unknown.value.context["ret_code"] == 20003


def test_rejected_sandbox_drops_its_template(lavas):
    plugin = LavasPlugin(lavas.config)
    original = lavas.handle

    def reject_sandbox(method, path, body):
        if (body or {}).get("Action") == "CreateAgentSandbox":
            lavas.mode = "ret20001"
        return original(method, path, body)

    lavas.handle = reject_sandbox
    with pytest.raises(MolqError) as caught:
        plugin.submit(spec(), where(lavas)[1], SCRIPT, None)
    assert caught.value.kind == "SUBMISSION_REJECTED"
    assert lavas.templates == {}


def test_cpu_budget_reserves_binds_and_releases_after_cleanup(lavas, tmp_path):
    state = tmp_path / "ledger" / "cpu.sqlite"
    settings = tmp_path / "cpu-budget.json"
    settings.write_text(
        json.dumps({"enabled": True, "max_cpu": 8, "state": str(state)})
    )
    config = {**lavas.config, "cpu_budget": str(settings)}
    plugin = LavasPlugin(config)
    job, project, _ = finish(lavas, plugin)
    sid = job["native_id"]

    def rows():
        with sqlite3.connect(state) as db:
            return db.execute(
                "SELECT cpu, kind, owner, remote_id, released FROM reservations"
            ).fetchall()

    assert rows() == [(6, "sandbox", f"molq:{RUN}", sid, None)]
    with pytest.raises(MolqError) as caught:  # 6 + 6 > 8
        plugin.submit(spec(), where(lavas, "f" * 32)[1], SCRIPT, None)
    assert caught.value.kind == "SUBMISSION_REJECTED"
    assert caught.value.context["used_cpu"] == 6
    lavas.undeletable.add(sid)
    plugin.query_many([sid], project)
    plugin.query_many([sid], project)
    assert rows()[0][4] is None  # unverified cleanup keeps the reservation
    lavas.undeletable.clear()
    plugin.query_many([sid], project)
    assert rows()[0][4] is not None
    plugin.submit(spec(), where(lavas, "f" * 32)[1], SCRIPT, None)  # room again


def test_harbor_check_refuses_a_moved_override_tag(lavas):
    plugin = LavasPlugin({**lavas.config, "harbor_check": True})
    lavas.tag("harbor.will/wise/compute", "ck-c", "sha256:" + "0" * 64)
    with pytest.raises(MolqError) as caught:
        plugin.submit(spec(), where(lavas)[1], SCRIPT, None)
    assert caught.value.kind == "SUBMISSION_REJECTED"
    assert "CreateSandboxTemplate" not in actions(lavas)
    lavas.tag("harbor.will/wise/compute", "ck-c", "sha256:" + "c" * 64)
    assert plugin.submit(spec(), where(lavas)[1], SCRIPT, None)["state"] == "queued"


def test_overrides_skip_harbor_without_harbor_check(lavas):
    plugin = LavasPlugin(lavas.config)
    assert plugin.submit(spec(), where(lavas)[1], SCRIPT, None)["state"] == "queued"
    assert lavas.harbor_requests == []


def test_resolved_tag_is_checked_again_before_create(lavas):
    """A Harbor-resolved tag is re-read by tag right before the template."""
    repo = "harbor.will/wise/compute"
    image = f"{repo}@sha256:" + "e" * 64
    lavas.tag(repo, "pipeline-0123456789abcdef", "sha256:" + "e" * 64)
    plugin = LavasPlugin(lavas.config)
    resolve = plugin.resolve_image

    def resolve_then_move(reference):
        found = resolve(reference)
        lavas.tag(repo, "pipeline-0123456789abcdef", "sha256:" + "0" * 64)
        return found

    plugin.resolve_image = resolve_then_move  # the tag moves after resolution
    job = spec(container={"image": image})
    with pytest.raises(MolqError) as caught:
        plugin.submit(job, where(lavas)[1], SCRIPT, None)
    assert caught.value.kind == "SUBMISSION_REJECTED"
    assert "CreateSandboxTemplate" not in actions(lavas)
    assert lavas.harbor_requests[-1].endswith("/pipeline-0123456789abcdef")
    plugin.resolve_image = resolve
    lavas.tag(repo, "pipeline-0123456789abcdef", "sha256:" + "e" * 64)
    job_wire = plugin.submit(job, where(lavas)[1], SCRIPT, None)
    assert job_wire["state"] == "queued"
    template = lavas.templates[f"molq-{RUN}"]
    assert template["Spec"]["Image"] == f"{repo}:pipeline-0123456789abcdef"


def test_check_reports_only_username_and_validity(lavas):
    assert LavasPlugin(lavas.config).check() == {"username": "tester", "valid": True}
    assert lavas.requests[-1]["path"] == "/api_keys/verify"


def test_connect_is_unsupported(lavas):
    plugin = LavasPlugin(lavas.config)
    job, _, _ = finish(lavas, plugin)
    with pytest.raises(MolqError) as caught:
        plugin.connect(job)
    assert caught.value.kind == "SCHEDULER_UNSUPPORTED"


def test_tls_pin_and_trust(lavas):
    if lavas.scheme != "https":
        pytest.skip("TLS applies to https base URLs")
    pinned = {k: v for k, v in lavas.config.items() if k != "ca_file"}
    plugin = LavasPlugin({**pinned, "pin_sha256": lavas.pin})
    assert plugin.submit(spec(), where(lavas)[1], SCRIPT, None)["state"] == "queued"
    sent = len(lavas.requests)
    for bad in ({**pinned, "pin_sha256": "0" * 64}, pinned):
        with pytest.raises(MolqError) as caught:
            LavasPlugin(bad).submit(spec(), where(lavas, "f" * 32)[1], SCRIPT, None)
        assert caught.value.kind == "SCHEDULER_UNAVAILABLE"
        assert caught.value.outcome == "not_applied"
    assert len(lavas.requests) == sent  # nothing reached the server
    insecure = LavasPlugin({**pinned, "insecure_skip_verify": True})
    assert insecure.submit(spec(), where(lavas, "f" * 32)[1], SCRIPT, None)


def test_missing_credential_is_named_not_leaked(lavas, monkeypatch):
    monkeypatch.delenv("FAKE_LAVAS_TEST_KEY")
    with pytest.raises(MolqError) as caught:
        LavasPlugin(lavas.config).submit(spec(), where(lavas)[1], SCRIPT, None)
    assert caught.value.kind == "SCHEDULER_UNAVAILABLE"
    assert KEY not in json.dumps(caught.value.to_wire())


def test_lavas_key_never_reaches_job_environment(lavas):
    plugin = LavasPlugin(lavas.config)
    directory = where(lavas)[1]
    by_name = spec(env={"FAKE_LAVAS_TEST_KEY": "x"})
    by_value = spec(container={"image": IMAGE, "env": {"TOKEN": KEY}})
    for bad in (by_name, by_value):
        with pytest.raises(MolqError) as caught:
            plugin.submit(bad, directory, SCRIPT, None)
        assert caught.value.kind == "INVALID_INPUT"
        assert KEY not in json.dumps(caught.value.to_wire())
    with pytest.raises(MolqError):
        plugin.submit(spec(), directory, f"echo {KEY}\n", None)
    assert lavas.requests == []


def staged_job(lavas, plugin, mounts, project):
    """Submit a job with mounts and bring its sandbox up."""
    directory = f"{project}/.molq/jobs/{RUN}"
    os.makedirs(project, exist_ok=True)
    lavas.outcome = (0, {"result.txt": "42\n"}, "hello\n")
    job = plugin.submit(
        spec(container={"image": IMAGE, "mounts": mounts}), directory, SCRIPT, None
    )
    lavas.run(job["native_id"])
    return job["native_id"], directory


def test_interrupted_staging_continues_with_the_missing_pieces(lavas):
    source = Path(lavas.shared) / "inputs"
    for index in range(1500):
        path = source / f"d{index % 9}" / f"{index}"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(str(index))
    project = f"{lavas.shared}/project"
    plugin = LavasPlugin(lavas.config)
    mounts = [{"source": str(source), "target": "/inputs", "read_only": True}]
    sid, _ = staged_job(lavas, plugin, mounts, project)
    lavas.fail_uploads_after = 2
    waiting = plugin.query_many([sid], project)[sid]
    assert waiting["state"] == "running" and lavas.started == 0
    assert waiting["native_diagnostic"]["phase"] == "staging_in"
    assert len(lavas.uploads) == 2
    lavas.fail_uploads_after = None
    # A new plugin process knows nothing: the sandbox says what is there.
    done = LavasPlugin(lavas.config).query_many([sid], project)[sid]
    assert lavas.started == 1 and done["state"] in ("running", "succeeded")
    names = [name for _, name in lavas.uploads if name.startswith(".molq-pack-")]
    assert len(names) == len(set(names)) > 3
    assert lavas.at(sid, "/inputs/d1/1").read_text() == "1"


def test_a_staging_step_is_bounded_in_time(lavas, monkeypatch):
    source = Path(lavas.shared) / "inputs"
    source.mkdir()
    (source / "x").write_text("x")
    project = f"{lavas.shared}/project"
    plugin = LavasPlugin(lavas.config)
    mounts = [{"source": str(source), "target": "/inputs", "read_only": True}]
    sid, _ = staged_job(lavas, plugin, mounts, project)
    object.__setattr__(plugin.settings, "stage_step_seconds", 0)
    waiting = plugin.query_many([sid], project)[sid]
    assert waiting["native_diagnostic"]["progress"] == (
        "0 of 2 input packs in the sandbox"
    )
    assert lavas.started == 0
    object.__setattr__(plugin.settings, "stage_step_seconds", 40)
    plugin.query_many([sid], project)
    assert lavas.started == 1


def test_mounts_are_read_only_inputs_under_shared_roots(lavas):
    plugin = LavasPlugin(lavas.config)
    for mount in (
        {"source": f"{lavas.shared}/in", "target": "/in"},
        {"source": "/etc", "target": "/in", "read_only": True},
        {"source": f"{lavas.shared}/in", "target": "in", "read_only": True},
    ):
        with pytest.raises(MolqError) as caught:
            plugin.validate(spec(container={"image": IMAGE, "mounts": [mount]}))
        assert caught.value.kind == "SCHEDULER_UNSUPPORTED"


BASE = {
    "api": "https://lavas.will",
    "api_key_env": "K",
    "resource_group": "c9965-1t-base",
    "user_group": "g",
    "owner": "me",
    "shared_roots": ["/mdata/me"],
}


def test_config_defaults_follow_willmat():
    config = LavasConfig.parse(BASE)
    assert config.exclude_mount_paths == ("/mdata", "/mdata_ec", "/WillRawData4")
    assert config.lifetime_seconds == 86400 and config.insecure_skip_verify is False


def test_config_harbor_and_image_build():
    config = LavasConfig.parse(
        {**BASE, "image_build": {"repository_prefix": "personal-me/molq"}}
    )
    assert config.harbor.host == "harbor.will"
    assert config.harbor.aliases == ("harbor.will.wq",)
    assert config.harbor.base_url == "https://harbor.will"
    build = config.image_build
    assert build is not None
    assert build.resource_groups == ("c9965-1t-base",)
    assert (build.cpu, build.memory_gib, build.timeout_seconds) == (4, 16, 86400)
    assert build.receipts.endswith("/molq-lavas/image-builds")
    assert LavasConfig.parse(BASE).image_build is None


@pytest.mark.parametrize(
    "bad",
    [
        {"storage": {"shared_roots": ["/mdata/me"]}},  # batch-job key
        {"harbor": {"host": "Harbor Will"}},
        {"harbor": {"api": "ftp://x"}},
        {"harbor": {"unknown": 1}},
        {"image_build": {"repository_prefix": "noslash"}},
        {"image_build": {"repository_prefix": "a/b", "receipts": "rel"}},
        {"image_build": {"repository_prefix": "a/b", "timeout_seconds": 0}},
        {"image_build": {"repository_prefix": "a/b", "extra": 1}},
        {"image_tags": {"harbor.will/a/b:t": "harbor.will/a/b:t"}},
        {"ttl_seconds": 600},  # batch-job key
        {"ttl_unit": "seconds"},  # always seconds now
        {"owner": None},
        {"shared_roots": ["/home/me"]},  # not excluded from the sandbox
        {"lifetime_seconds": 600},  # not longer than stage_reserve_seconds
        {"insecure_skip_verify": "yes"},
        {"insecure_skip_verify": True, "ca_file": "/x.pem"},
        {"cpu_budget": "relative.json"},
        {"unknown": 1},
    ],
)
def test_config_rejects(bad):
    raw = {**BASE, **bad}
    raw = {k: v for k, v in raw.items() if v is not None}
    with pytest.raises(MolqError) as caught:
        LavasConfig.parse(raw)
    assert caught.value.kind == "INVALID_INPUT"
    if "storage" in bad or "ttl_unit" in bad:
        assert "removed" in str(caught.value)
