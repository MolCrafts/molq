"""LavasPlugin against a fake Lavas API. Fixtures do not prove real Lavas works."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest
from fake_lavas import KEY

from molq.errors import MolqError
from molq.lavas import request as wire
from molq.lavas.config import LavasConfig
from molq.lavas.plugin import LavasPlugin
from molq.scheduler_plugin import OutcomeUnknown

IMAGE = "harbor.will/wise/compute@sha256:" + "c" * 64
RUN = "0123456789abcdef0123456789abcdef"
DIRECTORY = f"/shared/project/.molq/jobs/{RUN}"
SCRIPT = "molq_unit_0() (\n'python' '-V'\n)\nmolq_unit_0\nexit \"$?\"\n"


def spec(**execution):
    return {
        "resources": {"tasks": 2, "cpus_per_task": 3, "memory_bytes": "4000000000"},
        "scheduling": {},
        "execution": {
            "units": [
                {"id": "main", "command": {"kind": "argv", "argv": ["python", "-V"]}}
            ],
            "plan": {"kind": "unit", "ref": "main"},
            "env": {},
            "container": {
                "image": IMAGE,
                "env": {"OMP_NUM_THREADS": "1"},
                "workdir": "/work",
            },
            **execution,
        },
    }


def test_render_is_the_exact_submitted_request(lavas):
    plugin = LavasPlugin(lavas.config)
    rendered = json.loads(plugin.render(spec(), DIRECTORY, SCRIPT))
    job = rendered["job"]
    assert set(rendered) == {"Action", "job"} and rendered["Action"] == "CreateJob"
    assert job["Name"] == f"molq-{RUN}"
    assert job["RetryCount"] == 0 and job["HeadSpec"]["MaxRetryTimes"] == 0
    assert job["HeadSpec"]["Image"] == IMAGE
    assert job["HeadSpec"]["Resources"] == {"Cpu": 6, "Gpu": 0, "Memory": 4}
    assert job["HeadSpec"]["Env"] == {"OMP_NUM_THREADS": "1"}
    # Default isolation: the job sees only its own run directory, at /shared.
    assert job["HeadSpec"]["StorageSpec"] == {
        "WithStorageTypes": ["shared"],
        "ExcludeMountPaths": ["/scratch", "/home"],
        "MountOverrides": [
            {
                "MountPath": "/shared",
                "SubPath": f"project/.molq/jobs/{RUN}",
                "ReadOnly": False,
            }
        ],
    }
    command = job["HeadSpec"]["Command"]
    assert command.startswith("bash -c ")
    assert "exec >>/shared/stdout 2>>/shared/stderr" in command
    assert "exec python -V" in command and "mkdir" not in command
    assert "cd -- /work" in command
    assert lavas.requests == []  # render performs no I/O
    assert KEY not in json.dumps(rendered)
    submitted = plugin.submit(spec(), DIRECTORY, SCRIPT, "pilot-key-1")
    sent = lavas.requests[0]["body"]
    expected = dict(rendered)
    expected["job"] = {
        **rendered["job"],
        "Labels": {**rendered["job"]["Labels"], "molq-request-key": "pilot-key-1"},
    }
    assert sent == expected
    assert (
        submitted["state"] == "queued" and submitted["raw_state"] == "JOB_STATE_PENDING"
    )
    assert submitted["workdir"] == DIRECTORY
    assert submitted["stdout_path"] == f"{DIRECTORY}/stdout"
    assert submitted["incarnation"] == submitted["native_id"]


def test_unisolated_storage_mounts_types_whole(lavas):
    config = {**lavas.config, "storage": {**lavas.config["storage"], "isolate": "none"}}
    job = json.loads(LavasPlugin(config).render(spec(), DIRECTORY, SCRIPT))["job"]
    assert job["HeadSpec"]["StorageSpec"] == {
        "WithStorageTypes": ["shared"],
        "ExcludeMountPaths": ["/scratch"],
    }
    command = job["HeadSpec"]["Command"]
    assert f"mkdir -p -- {DIRECTORY}" in command
    assert f"exec >>{DIRECTORY}/stdout" in command
    with pytest.raises(MolqError) as caught:
        LavasPlugin(config).validate(
            spec(
                container={
                    "image": IMAGE,
                    "mounts": [{"source": "/shared/x", "target": "/shared"}],
                }
            )
        )
    assert caught.value.kind == "SCHEDULER_UNSUPPORTED"


def test_project_isolation_mounts_only_the_project_folder(lavas):
    config = {
        **lavas.config,
        "storage": {**lavas.config["storage"], "isolate": "project"},
    }
    plugin = LavasPlugin(config)
    job = json.loads(plugin.render(spec(), DIRECTORY, SCRIPT))["job"]
    # The experiment folder appears at /shared; .molq is just a subfolder of it.
    assert job["HeadSpec"]["StorageSpec"] == {
        "WithStorageTypes": ["shared"],
        "ExcludeMountPaths": ["/scratch", "/home"],
        "MountOverrides": [
            {"MountPath": "/shared", "SubPath": "project", "ReadOnly": False}
        ],
    }
    command = job["HeadSpec"]["Command"]
    assert f"exec >>/shared/.molq/jobs/{RUN}/stdout" in command
    assert "mkdir" not in command
    # A project folder equal to the shared root would expose the whole storage.
    with pytest.raises(MolqError) as caught:
        plugin.render(spec(), f"/shared/.molq/jobs/{RUN}", SCRIPT)
    assert caught.value.kind == "SCHEDULER_UNSUPPORTED"
    # Extra mounts are refused: the project folder is the only thing the job sees.
    with pytest.raises(MolqError):
        plugin.render(
            spec(
                container={
                    "image": IMAGE,
                    "mounts": [
                        {"source": "/shared/x", "target": "/shared", "read_only": True}
                    ],
                }
            ),
            DIRECTORY,
            SCRIPT,
        )
    # Fail closed without the declared mount paths.
    storage = {k: v for k, v in config["storage"].items() if k != "mount_paths"}
    with pytest.raises(MolqError) as caught:
        LavasPlugin({**config, "storage": storage}).submit(
            spec(), DIRECTORY, SCRIPT, None
        )
    assert "mount_paths" in str(caught.value)


def test_read_only_input_mount_and_exclusions(lavas):
    storage = {
        **lavas.config["storage"],
        "shared_roots": ["/shared", "/results", "/other"],
        "mount_paths": ["/shared", "/results", "/other", "/scratch"],
    }
    plugin = LavasPlugin({**lavas.config, "storage": storage})
    mount = {
        "source": "/results/agent/run1/out",
        "target": "/results",
        "read_only": True,
    }
    verifier = spec(container={"image": IMAGE, "mounts": [mount]})
    head = json.loads(plugin.render(verifier, DIRECTORY, SCRIPT))["job"]["HeadSpec"]
    assert head["StorageSpec"]["MountOverrides"] == [
        {
            "MountPath": "/shared",
            "SubPath": f"project/.molq/jobs/{RUN}",
            "ReadOnly": False,
        },
        {"MountPath": "/results", "SubPath": "agent/run1/out", "ReadOnly": True},
    ]
    assert head["StorageSpec"]["ExcludeMountPaths"] == ["/scratch", "/other"]
    assert "/home" not in head["StorageSpec"]["ExcludeMountPaths"]  # not declared
    for bad in (
        {"source": "/results/agent/out", "target": "/inputs", "read_only": True},
        {"source": "/elsewhere/out", "target": "/elsewhere"},
    ):
        with pytest.raises(MolqError) as caught:
            plugin.validate(spec(container={"image": IMAGE, "mounts": [bad]}))
        assert caught.value.kind == "SCHEDULER_UNSUPPORTED"
    same_root = spec(
        container={
            "image": IMAGE,
            "mounts": [{"source": "/shared/in", "target": "/shared"}],
        }
    )
    with pytest.raises(MolqError) as caught:
        plugin.render(same_root, DIRECTORY, SCRIPT)
    assert caught.value.kind == "SCHEDULER_UNSUPPORTED"
    twice = spec(
        container={"image": IMAGE, "mounts": [mount, {**mount, "source": "/results/b"}]}
    )
    with pytest.raises(MolqError):
        plugin.validate(twice)


def test_multi_unit_uses_the_kernel_allocation_script(lavas):
    plugin = LavasPlugin(lavas.config)
    body = json.loads(plugin.render(spec(env={"A": "1"}), DIRECTORY, SCRIPT))
    assert "exec bash -c" in body["job"]["HeadSpec"]["Command"]
    assert "molq_unit_0" in body["job"]["HeadSpec"]["Command"]


@pytest.mark.parametrize(
    ("change", "kind"),
    [
        (
            {"execution": {"units": spec()["execution"]["units"]}},
            "SCHEDULER_UNSUPPORTED",
        ),
        (
            {
                "resources": {
                    "accelerators": [
                        {"kind": "gpu", "quantity": 1, "scope": "per_node"}
                    ]
                }
            },
            "SCHEDULER_UNSUPPORTED",
        ),
        ({"resources": {"nodes": 2}}, "SCHEDULER_UNSUPPORTED"),
        ({"resources": {"time_limit_seconds": 60}}, "SCHEDULER_UNSUPPORTED"),
        ({"scheduling": {"partition": "x"}}, "SCHEDULER_UNSUPPORTED"),
    ],
)
def test_validate_rejects_unrepresentable_jobs(lavas, change, kind):
    plugin = LavasPlugin(lavas.config)
    with pytest.raises(MolqError) as caught:
        plugin.validate({**spec(), **change})
    assert caught.value.kind == kind


def test_directory_must_be_on_shared_storage(lavas):
    plugin = LavasPlugin(lavas.config)
    with pytest.raises(MolqError) as caught:
        plugin.render(spec(), f"/home/u/.molq/jobs/{RUN}", SCRIPT)
    assert caught.value.kind == "INVALID_INPUT"
    with pytest.raises(MolqError):
        plugin.render(spec(), "/shared/not-a-run-dir", SCRIPT)


def test_config_has_no_verification_switch():
    base = {
        "api": "https://lavas.example",
        "api_key_env": "K",
        "resource_group": "cpu",
        "user_group": "g",
        "storage": {"shared_roots": ["/shared"]},
    }
    assert LavasConfig.parse(base).ca_file is None
    default = {k: v for k, v in base.items() if k != "api"}
    assert LavasConfig.parse(default).api == "http://api.lavas.will"
    for bad in (
        {"api": "http://api.lavas.will", "ca_file": "/x.pem"},
        {"api": "http://api.lavas.will", "pin_sha256": "a" * 64},
        {"api": "ftp://lavas.example"},
        {"auth_header": "Authorization"},
        {"verify": False},
        {"insecure": True},
        {"pin_sha256": "abc"},
        {"storage": {"shared_roots": []}},
    ):
        with pytest.raises(MolqError):
            LavasConfig.parse({**base, **bad})


@pytest.mark.parametrize(
    ("raw", "state"),
    [
        ("JOB_STATE_UNSPECIFIED", "unknown"),
        ("JOB_STATE_ACCEPTED", "queued"),
        ("JOB_STATE_PENDING", "queued"),
        ("JOB_STATE_INITIALIZING", "queued"),
        ("JOB_STATE_RUNNING", "running"),
        ("JOB_STATE_UNHEALTHY", "running"),
        ("JOB_STATE_RESTARTING", "running"),
        ("JOB_STATE_RECOVERING", "running"),
        ("JOB_STATE_SUCCEEDED", "succeeded"),
        ("JOB_STATE_FINISHED", "succeeded"),
        ("JOB_STATE_FAILED", "failed"),
        ("JOB_STATE_ERROR_FINISHED", "failed"),
        ("JOB_STATE_CANCELLED", "cancelled"),
        ("JOB_STATE_EVICTED", "unknown"),
        ("JOB_STATE_DELETED", "unknown"),
        ("SOMETHING_NEW", "unknown"),
    ],
)
def test_state_normalisation(raw, state):
    job = wire.normalize(
        {
            "Id": "j1",
            "State": raw,
            "Labels": {"molq-run-id": RUN},
            "Pods": [{"PodName": "p0", "Phase": "Failed", "Reason": "OOMKilled"}],
            "CreateTime": "2026-11-17T00:00:00Z",
            "EndTime": None,
        },
        "/shared/project",
    )
    assert job["state"] == state and job["raw_state"] == raw
    assert job["native_diagnostic"] == {
        "Pods": [{"PodName": "p0", "Phase": "Failed", "Reason": "OOMKilled"}]
    }
    assert job["submitted_at"] == "2026-11-17T00:00:00Z" and job["ended_at"] is None
    assert job["stderr_path"] == f"{DIRECTORY}/stderr"


def test_query_and_absent_jobs(lavas):
    plugin = LavasPlugin(lavas.config)
    job = plugin.submit(spec(), DIRECTORY, SCRIPT, None)
    lavas.jobs[job["native_id"]]["State"] = "JOB_STATE_RUNNING"
    jobs = plugin.query_many([job["native_id"], "missing"], "/shared/project")
    assert list(jobs) == [job["native_id"]]
    assert jobs[job["native_id"]]["state"] == "running"
    assert [j["native_id"] for j in plugin.list_jobs("/shared/project")] == [
        job["native_id"]
    ]


def test_request_key_reconciliation_after_uncertain_submit(lavas):
    plugin = LavasPlugin(lavas.config)
    lavas.mode = "drop"
    with pytest.raises(OutcomeUnknown):
        plugin.submit(spec(), DIRECTORY, SCRIPT, "k" * 100)
    since = datetime.now(UTC)
    found = plugin.recover_submission(DIRECTORY, since, None, None, None, "k" * 100)
    assert found["name"] == f"molq-{RUN}"
    label = next(iter(lavas.jobs.values()))["Labels"]["molq-request-key"]
    assert label == wire.label_value("k" * 100) and label.startswith("sha256-")
    with pytest.raises(OutcomeUnknown):
        plugin.recover_submission(DIRECTORY, since, None, None, None, "other-key")
    other = f"/shared/project/.molq/jobs/{'f' * 32}"
    with pytest.raises(OutcomeUnknown):
        plugin.recover_submission(other, since, None, None, None, None)


@pytest.mark.parametrize("status", [408, 409, 425, 429, 404, 500, 503])
def test_unproven_http_failures_are_unknown(lavas, status):
    plugin = LavasPlugin(lavas.config)
    lavas.mode = f"status{status}"
    with pytest.raises(OutcomeUnknown):
        plugin.submit(spec(), DIRECTORY, SCRIPT, None)
    job = plugin.submit(spec(), DIRECTORY, SCRIPT, None)
    lavas.mode = f"status{status}"
    with pytest.raises(OutcomeUnknown):
        plugin.cancel(job)


@pytest.mark.parametrize("status", [400, 401, 403, 422])
def test_refusal_statuses_are_not_applied(lavas, status):
    lavas.mode = f"status{status}"
    with pytest.raises(MolqError) as caught:
        LavasPlugin(lavas.config).submit(spec(), DIRECTORY, SCRIPT, None)
    assert caught.value.kind == "SUBMISSION_REJECTED"
    assert caught.value.outcome == "not_applied"


def test_submit_failures_map_to_outcomes(lavas):
    plugin = LavasPlugin(lavas.config)
    lavas.mode = "status400"
    with pytest.raises(MolqError) as caught:
        plugin.submit(spec(), DIRECTORY, SCRIPT, None)
    assert (
        caught.value.kind == "SUBMISSION_REJECTED"
        and caught.value.outcome == "not_applied"
    )
    lavas.mode = "status500"
    with pytest.raises(OutcomeUnknown):
        plugin.submit(spec(), DIRECTORY, SCRIPT, None)
    lavas.mode = "ret20001"
    with pytest.raises(MolqError) as caught:
        plugin.submit(spec(), DIRECTORY, SCRIPT, None)
    assert caught.value.kind == "SUBMISSION_REJECTED"
    assert caught.value.context == {
        "ret_code": 20001,
        "msg": "INVALID_PARAMS",
        "req_uuid": "r2",
    }
    lavas.mode = "ret20003"
    with pytest.raises(OutcomeUnknown) as unknown:
        plugin.submit(spec(), DIRECTORY, SCRIPT, None)
    assert unknown.value.context["ret_code"] == 20003


def test_requests_use_confirmed_wire_shapes(lavas):
    plugin = LavasPlugin(lavas.config)
    job = plugin.submit(spec(), DIRECTORY, SCRIPT, "rk")
    plugin.query_many([job["native_id"]], "/shared/project")
    plugin.cancel(job)
    create, listing, cancel = lavas.requests
    assert create["method"] == "POST" and create["path"] == "/dynamic"
    assert set(create["body"]) == {"Action", "job"}
    assert listing["method"] == "GET" and listing["query"]["Action"] == "ListJobs"
    assert json.loads(listing["query"]["filter"]) == {"id": [job["native_id"]]}
    assert listing["query"]["page"] == "1" and listing["query"]["pageSize"] == "100"
    assert cancel["body"] == {"Action": "CancelJob", "id": job["native_id"]}


def test_check_reports_only_username_and_validity(lavas):
    assert LavasPlugin(lavas.config).check() == {"username": "tester", "valid": True}
    assert lavas.requests[-1]["path"] == "/api_keys/verify"


def test_cancel_outcomes(lavas):
    plugin = LavasPlugin(lavas.config)
    job = plugin.submit(spec(), DIRECTORY, SCRIPT, None)
    lavas.mode = "drop"
    with pytest.raises(OutcomeUnknown):
        plugin.cancel(job)
    assert plugin.cancel(job) == {"outcome": "accepted"}
    finished = {**job, "state": "succeeded"}
    assert plugin.cancel(finished) == {"outcome": "already_terminal"}
    lavas.mode = "status400"
    with pytest.raises(MolqError) as caught:
        plugin.cancel(job)
    assert caught.value.kind == "CANCEL_REJECTED"


def test_tls_pin_and_trust(lavas):
    if lavas.scheme != "https":
        pytest.skip("TLS applies to https base URLs")
    pinned = {**lavas.config, "pin_sha256": lavas.pin}
    del pinned["ca_file"]
    plugin = LavasPlugin(pinned)
    assert plugin.submit(spec(), DIRECTORY, SCRIPT, None)["state"] == "queued"
    wrong = LavasPlugin({**pinned, "pin_sha256": "0" * 64})
    sent = len(lavas.requests)
    with pytest.raises(MolqError) as caught:
        wrong.submit(spec(), DIRECTORY, SCRIPT, None)
    assert (
        caught.value.kind == "SCHEDULER_UNAVAILABLE"
        and caught.value.outcome == "not_applied"
    )
    assert len(lavas.requests) == sent  # nothing reached the server
    untrusted = {k: v for k, v in lavas.config.items() if k != "ca_file"}
    with pytest.raises(MolqError) as caught:
        LavasPlugin(untrusted).submit(spec(), DIRECTORY, SCRIPT, None)
    assert caught.value.kind == "SCHEDULER_UNAVAILABLE"
    assert len(lavas.requests) == sent


def test_insecure_skip_verify_accepts_untrusted_certificate(lavas):
    if lavas.scheme != "https":
        pytest.skip("TLS applies to https base URLs")
    untrusted = {k: v for k, v in lavas.config.items() if k != "ca_file"}
    plugin = LavasPlugin({**untrusted, "insecure_skip_verify": True})
    assert plugin.submit(spec(), DIRECTORY, SCRIPT, None)["state"] == "queued"


def test_insecure_skip_verify_validation():
    base = {
        "api": "https://lavas.will",
        "api_key_env": "K",
        "resource_group": "cpu",
        "user_group": "g",
        "storage": {"shared_roots": ["/shared"]},
    }
    assert LavasConfig.parse(base).insecure_skip_verify is False
    assert LavasConfig.parse(
        {**base, "insecure_skip_verify": True}
    ).insecure_skip_verify
    for bad in (
        {"insecure_skip_verify": "yes"},
        {"insecure_skip_verify": True, "ca_file": "/x.pem"},
        {"insecure_skip_verify": True, "pin_sha256": "a" * 64},
    ):
        with pytest.raises(MolqError):
            LavasConfig.parse({**base, **bad})


def test_missing_credential_is_named_not_leaked(lavas, monkeypatch):
    monkeypatch.delenv("FAKE_LAVAS_TEST_KEY")
    plugin = LavasPlugin(lavas.config)
    with pytest.raises(MolqError) as caught:
        plugin.submit(spec(), DIRECTORY, SCRIPT, None)
    assert caught.value.kind == "SCHEDULER_UNAVAILABLE"
    assert caught.value.context == {"variable": "FAKE_LAVAS_TEST_KEY"}


def test_isolation_fails_closed_without_declared_mount_paths(lavas):
    storage = {k: v for k, v in lavas.config["storage"].items() if k != "mount_paths"}
    plugin = LavasPlugin({**lavas.config, "storage": storage})
    assert json.loads(plugin.render(spec(), DIRECTORY, SCRIPT))["job"]
    with pytest.raises(MolqError) as caught:
        plugin.submit(spec(), DIRECTORY, SCRIPT, None)
    assert caught.value.kind == "SCHEDULER_UNSUPPORTED"
    assert "mount_paths" in str(caught.value)
    assert lavas.requests == []
    with pytest.raises(MolqError):
        LavasConfig.parse(
            {**lavas.config, "storage": {**storage, "mount_paths": ["/scratch"]}}
        )


def test_lavas_key_never_reaches_job_environment(lavas):
    plugin = LavasPlugin(lavas.config)
    by_name = spec(env={"FAKE_LAVAS_TEST_KEY": "x"})
    by_value = spec(container={"image": IMAGE, "env": {"TOKEN": KEY}})
    for bad in (by_name, by_value):
        with pytest.raises(MolqError) as caught:
            plugin.submit(bad, DIRECTORY, SCRIPT, None)
        assert caught.value.kind == "INVALID_INPUT"
        assert KEY not in json.dumps(caught.value.to_wire())
    with pytest.raises(MolqError):
        plugin.submit(spec(), DIRECTORY, f"echo {KEY}\n", None)
    assert lavas.requests == []
    plugin.submit(spec(), DIRECTORY, SCRIPT, None)
    head = lavas.requests[0]["body"]["job"]["HeadSpec"]
    assert head["Env"] == {"OMP_NUM_THREADS": "1"}
    assert KEY not in json.dumps(lavas.requests[0]["body"])
