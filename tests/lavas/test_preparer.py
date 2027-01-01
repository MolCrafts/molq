"""The ``lavas`` image preparer against fake Lavas ImageBuild and Harbor.

Fixtures do not prove real Lavas or Harbor work.
"""

from __future__ import annotations

import hashlib
import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from fake_lavas import OWNER

from molq.errors import MolqError
from molq.image import ImageRequest
from molq.lavas.api import Lavas
from molq.lavas.build_api import log_outcome
from molq.lavas.failures import RequestFailure
from molq.lavas.harbor import Harbor
from molq.lavas.image import LavasImageBuilder
from molq.lavas.image_context import context_digest
from molq.lavas.waiting import locked

BASE_REPO = "harbor.will/willmat/base/python"
BASE_DIGEST = "sha256:" + "b" * 64
BASE = f"{BASE_REPO}@{BASE_DIGEST}"
BASE_TAG = "mirror-" + "9" * 64
PREFIX = "personal-tester/molq"


@pytest.fixture(autouse=True)
def clock(lavas, monkeypatch):
    """Waiting takes no time: it only moves this clock."""
    lavas.clock = [0.0]

    def sleep(seconds):
        lavas.clock[0] += seconds

    fake = SimpleNamespace(sleep=sleep, monotonic=lambda: lavas.clock[0])
    monkeypatch.setattr("molq.lavas.waiting.time", fake)


@pytest.fixture
def build(lavas, tmp_path):
    """A cluster file with image_build, a context, and a tagged base image."""
    lavas.tag(BASE_REPO, BASE_TAG, BASE_DIGEST)
    lavas.tag(BASE_REPO, "latest", "sha256:" + "0" * 64)  # unrelated
    config = {
        **lavas.config,
        "image_build": {
            "repository_prefix": PREFIX,
            "receipts": str(tmp_path / "receipts"),
            "poll_seconds": 1,
            "timeout_seconds": 100,
        },
    }
    context = tmp_path / "context"
    context.mkdir()
    (context / "Dockerfile").write_text(f"FROM {BASE}\nRUN echo molq > /marker\n")
    lavas.config = config
    lavas.context = context
    lavas.receipts = tmp_path / "receipts"
    return lavas


def preparer(lavas):
    return LavasImageBuilder(lavas.config)


def unsent():
    kind = "IMAGE_BACKEND_UNAVAILABLE"
    return RequestFailure("Lavas", "a call", kind, "refused", verdict="unsent")


def request(lavas, **changes):
    fields = {
        "profile": {"context": str(lavas.context), "family": "tiny"},
        **changes,
    }
    return ImageRequest(**fields)


def builds_created(lavas):
    return [
        r["body"]
        for r in lavas.requests
        if r["path"] == "/dynamic" and r["body"]["Action"] == "CreateImageBuild"
    ]


def expected_target(lavas):
    files = {
        "Dockerfile": hashlib.sha256(
            (lavas.context / "Dockerfile").read_bytes()
        ).hexdigest()
    }
    digest = context_digest(files)
    return f"harbor.will/{PREFIX}-tiny:pipeline-{digest[:16]}", digest


def test_plan_resolves_without_building_or_writing(build):
    plan = preparer(build).plan(request(build)).details
    target, digest = expected_target(build)
    assert plan["target"] == target
    assert plan["context_sha256"] == digest
    assert plan["tag"] == "pipeline-" + digest[:16]
    assert plan["name"] == "wm-image-tiny-" + plan["build_key"][:16]
    assert plan["build_key"] == hashlib.sha256(target.encode()).hexdigest()
    assert plan["base_images"] == [
        {
            "requested": BASE,
            "transport": f"{BASE_REPO}:{BASE_TAG}",
            "digest": BASE_DIGEST,
        }
    ]
    assert plan["target_digest"] is None and plan["receipt"] is None
    assert plan["resources"] == {
        "cpu": 4,
        "memory_gib": 16,
        "resource_groups": ["c9965-1t-base"],
    }
    assert build.requests == []  # no Lavas call at all
    assert not build.receipts.exists()


def test_build_success_returns_harbor_digest(build):
    image = preparer(build).build(request(build))
    target, digest = expected_target(build)
    (body,) = builds_created(build)
    rendered = body["ImageBuild"]["Dockerfile"]
    assert rendered == f"FROM {BASE_REPO}:{BASE_TAG}\nRUN echo molq > /marker\n"
    assert body["ImageBuild"]["ImageNames"] == [target]
    assert body["ImageBuild"]["Resources"] == {
        "Cpu": 4,
        "Memory": 16,
        "Gpu": 0,
        "ResourceGroups": ["c9965-1t-base"],
        "MachineType": [],
    }
    assert body["ImageBuild"]["Labels"]["owner"] == OWNER
    pushed = "sha256:" + hashlib.sha256(rendered.encode()).hexdigest()
    repo = target.rsplit(":", 1)[0]
    assert image.reference == f"{target}@{pushed}"  # Lavas pulls by the tag.
    details = image.details
    assert details["tag"] == "pipeline-" + digest[:16]
    assert details["build_id"].startswith("image-build-")
    assert details["context_sha256"] == digest
    assert details["base_images"][0]["transport"] == f"{BASE_REPO}:{BASE_TAG}"
    assert details["rendered_dockerfile_sha256"] == pushed.removeprefix("sha256:")
    out = Path(details["receipt"]).parent
    receipt = json.loads((out / "receipt.json").read_text())
    assert receipt["state"] == "SUCCEEDED" and receipt["image"] == f"{repo}@{pushed}"
    assert receipt["catalog_entry"] == {
        "image": f"{repo}@{pushed}",
        "tags": [details["tag"]],
    }
    assert (out / "Dockerfile.lavas").read_text() == rendered
    assert json.loads((out / "logs.json").read_text())["Logs"]
    assert json.loads((out / "spec.json").read_text()) == body
    assert details["target"] == target  # what a cluster names as its image


def test_repeated_prepare_reuses_the_build(build):
    first = preparer(build).build(request(build))
    again = preparer(build).build(request(build))
    assert again.reference == first.reference
    assert len(builds_created(build)) == 1
    # Receipts lost: the ImageBuild with the same name and target is adopted.
    for path in sorted(build.receipts.rglob("*"), reverse=True):
        path.unlink() if path.is_file() else path.rmdir()
    adopted = preparer(build).build(request(build))
    assert adopted.reference == first.reference
    assert adopted.details["reused_build"] is True
    assert len(builds_created(build)) == 1


def test_moved_target_tag_is_refused(build):
    first = preparer(build).build(request(build))
    repo, tag = first.details["target"].rsplit(":", 1)
    build.tag(repo, tag, "sha256:" + "e" * 64)
    for lock in (None, first.details):
        with pytest.raises(MolqError) as caught:
            preparer(build).build(request(build, lock=lock))
        assert caught.value.kind == "IMAGE_TARGET_CHANGED"


def test_lock_is_reused_without_lavas(build):
    first = preparer(build).build(request(build))
    build.requests.clear()
    locked = preparer(build).build(request(build, lock=first.details))
    assert locked.reference == first.reference
    assert locked.details["reused_lock"] is True
    assert build.requests == []
    other = {**first.details, "context_sha256": "0" * 64}
    with pytest.raises(MolqError) as caught:
        preparer(build).build(request(build, lock=other))
    assert caught.value.kind == "INVALID_INPUT"


def test_build_failure_is_reported_with_receipt(build):
    build.build_result = "FAILED"
    with pytest.raises(MolqError) as caught:
        preparer(build).build(request(build))
    assert caught.value.kind == "IMAGE_BUILD_FAILED"
    receipt = json.loads(Path(caught.value.context["receipt"]).read_text())
    assert receipt["state"] == "FAILED" and "image" not in receipt


def test_timeout_cancels_the_build(build):
    build.build_result = "RUNNING"
    with pytest.raises(MolqError) as caught:
        preparer(build).build(request(build))
    assert caught.value.kind == "IMAGE_BUILD_TIMEOUT"
    (item,) = build.builds.values()
    assert item["State"] == "IMAGE_BUILD_STATE_CANCELLED"
    # molq ended it, not the Dockerfile: the same context can be built again.
    build.build_result = "SUCCEEDED"
    build.requeue = True
    image = preparer(build).build(request(build))
    assert image.details["build_id"] != item["Id"]
    assert len(builds_created(build)) == 2
    assert preparer(build).build(request(build)).reference == image.reference
    assert len(builds_created(build)) == 2


def test_a_cancelled_build_that_still_runs_is_not_built_twice(build, monkeypatch):
    build.build_result = "RUNNING"
    with pytest.raises(MolqError):
        preparer(build).build(request(build))
    monkeypatch.setattr("molq.lavas.build_api.ImageBuilds.settle", lambda *a, **k: None)
    (item,) = build.builds.values()
    item["State"] = "IMAGE_BUILD_STATE_RUNNING"
    with pytest.raises(MolqError, match="not ended") as caught:
        preparer(build).build(request(build))
    assert caught.value.kind == "IMAGE_BACKEND_UNAVAILABLE"
    assert len(builds_created(build)) == 1
    # It was pushed before the cancellation came: that is the image.
    build.push(item)
    item["State"] = "IMAGE_BUILD_STATE_SUCCEEDED"
    assert preparer(build).build(request(build)).details["build_id"] == item["Id"]
    assert len(builds_created(build)) == 1


def test_another_process_waits_for_the_same_image(build):
    plan = preparer(build).plan(request(build)).details
    out = Path(plan["receipt_dir"])
    out.mkdir(parents=True)
    with locked(out.with_suffix(".lock")):
        with pytest.raises(MolqError, match="builds this image") as caught:
            preparer(build).build(request(build))
    assert caught.value.kind == "STATE_BUSY"
    assert build.clock[0] >= 100 and build.requests == []


def test_a_command_that_prints_like_the_builder_is_no_evidence():
    target = "harbor.will/a/b:c"
    printed = "#7 3.1 solver: failed to solve, trying the next backend\n#7 4.0 ok"
    pushed = f"pushing manifest for {target}@sha256:{'a' * 64} 0.2s done"
    end = "\nScanning supported plugins"
    assert log_outcome(printed, target) is None
    assert log_outcome(f"#7 1.0 {pushed}{end}", target) is None
    assert log_outcome(f"{printed}\n#9 {pushed}{end}", target) == "SUCCEEDED"
    failed = '#7 ERROR: process "x" did not complete successfully: exit code: 1'
    assert log_outcome(failed, target) == "FAILED"
    assert log_outcome("ERROR: failed to solve: x", target) == "FAILED"


def test_base_tag_change_is_refused_before_building(build, monkeypatch):
    build.tag(BASE_REPO, BASE_TAG, "sha256:" + "c" * 64)
    build.untagged.add(BASE_DIGEST)  # the pinned digest lost its tag
    with pytest.raises(MolqError) as caught:
        preparer(build).plan(request(build))
    assert caught.value.kind == "INVALID_INPUT"  # nothing names the pin now
    # Harbor still lists the pinned digest with the tag, but the tag moved.
    build.tag(BASE_REPO, BASE_TAG, BASE_DIGEST)
    monkeypatch.setattr(Harbor, "digest", lambda *a: "sha256:" + "c" * 64)
    with pytest.raises(MolqError) as caught:
        preparer(build).build(request(build))
    assert caught.value.kind == "IMAGE_BASE_CHANGED"
    assert builds_created(build) == []


def test_base_tag_change_during_build_blocks_approval(build):
    def move(item):
        if item["State"] == "IMAGE_BUILD_STATE_SUCCEEDED":
            build.tag(BASE_REPO, BASE_TAG, "sha256:" + "c" * 64)

    build.on_build_read = move
    with pytest.raises(MolqError) as caught:
        preparer(build).build(request(build))
    assert caught.value.kind == "IMAGE_BASE_CHANGED"
    assert "cannot be approved" in str(caught.value)


@pytest.mark.parametrize(
    "dockerfile, message",
    [
        ("FROM harbor.will/willmat/base/python:3.12\n", "digest pinned"),
        (f"FROM {BASE} AS a\nFROM python:3.12\n", "digest pinned"),
        ("FROM docker.io/library/python@sha256:" + "b" * 64 + "\n", "internal"),
        (f"FROM {BASE}\nCOPY app.py /app/\n", "COPY"),
        (f"FROM {BASE}\nADD \\\n  data.tar /data/\n", "ADD"),
        (f"FROM {BASE}\n  FROM python:latest\n", "digest pinned"),
        (f"FROM {BASE}\nFR\\\nOM python:latest\n", "digest pinned"),
        (f"FROM {BASE}\nFROM \\\n# note\n\n python:latest\n", "digest pinned"),
        (f"FROM {BASE}\nRUN echo \\\\\nFROM python:latest\n", "digest pinned"),
        (f"\ufeffFROM python:latest\nFROM {BASE}\n", "digest pinned"),
        (f"FROM --platform=linux/amd64 python:3\nFROM {BASE}\n", "digest pinned"),
        (f"FROM later\nFROM {BASE} AS later\n", "digest pinned"),
        (f"FROM {BASE}\nCOPY --from=python:latest /x /x\n", "digest pinned"),
        (f"FROM {BASE}\nCOPY --chown=0 --from=python:3 /x /x\n", "digest pinned"),
        (f"FROM {BASE}\nCOPY --from=0 /x /x\n", "digest pinned"),
        (f"FROM {BASE}\nCOPY '--from=0' /x /x\n", "COPY"),
        (f"FROM {BASE}\nCOPY x --from=y /x\n", "COPY"),
        (f"FROM {BASE}\nRUN --mount=type=bind,from=python:3 true\n", "digest pinned"),
        (f"FROM {BASE}\nONBUILD COPY --from=python:3 /x /x\n", "digest pinned"),
        (f"FROM {BASE}\nCOPY --fr\\om=python:3 /x /x\n", "quotes"),
        (f"# escape=`\nFROM {BASE}\nRUN a \\\nFROM python:3\n", "escape"),
        (f"FROM {BASE}\nRUN echo '<<A b'\nFROM python:3\nA\n", "digest pinned"),
        (f"FROM {BASE}\nRUN <<A\nx\nA\nFROM python:3\n", "digest pinned"),
        (f"FROM {BASE}\nRUN --mount=type=bind,target=/s true\n", "from="),
        (f"FROM {BASE}\nRUN --mount=target=/s true\n", "from="),
        (f"FROM {BASE}\nRUN --mount=type=cache,TYPE=bind,target=/s x\n", "from="),
        (f'FROM {BASE}\nCOPY ["app.py","/app/"]\n', "COPY"),
        (f'FROM {BASE}\nCOPY ["app.py", "/app/"]\n', "COPY"),
        (f'FROM {BASE}\nCOPY ["<<EOF", "/app/"]\n', "COPY"),
        (f'FROM {BASE}\nCOPY ["a", 1]\n', "strings"),
        (f'FROM {BASE}\nADD ["https://e.org/a", "b", "/a"]\n', "ADD"),
        (f'FROM {BASE}\nADD ["https://e.org/a", "/a"\n', "ADD"),
        (f"FROM {BASE}\nCOPY app.py\n", "destination"),
        (f"FROM {BASE}\nCOPY <<<app.py /x\n", "COPY"),
        (f"# syntax=docker/dockerfile:1\nFROM {BASE}\n", "syntax"),
        (f"\ufeff#Syntax = docker/dockerfile:1 x\r\nFROM {BASE}\n", "syntax"),
        (f"# check=skip=all\n# syntax=a/b\nFROM {BASE}\n", "syntax"),
        (f"#!/usr/bin/env x\n# syntax=a/b\nFROM {BASE}\n", "syntax"),
        (f"//syntax=a/b\nFROM {BASE}\n", "syntax"),
        (f"#!/x\n// syntax=a/b\nFROM {BASE}\n", "syntax"),
        (f"# syntax=docker.io/a/b@sha256:{'b' * 64}\nFROM {BASE}\n", "internal"),
        ('{"syntax": "a/b", "x": "FROM y"}\n', "digest pinned"),
        (f"#!/x\n# escape=`\nFROM {BASE}\n", "escape"),
    ],
)
def test_refusals(build, dockerfile, message):
    (build.context / "Dockerfile").write_text(dockerfile)
    with pytest.raises(MolqError) as caught:
        preparer(build).plan(request(build))
    assert caught.value.kind == "INVALID_INPUT"
    assert message in str(caught.value)
    assert build.requests == []


def test_accepted_dockerfile_forms(build):
    (build.context / "Dockerfile").write_text(
        f"FROM {BASE} AS base\nFROM base\n"
        f"COPY --from={BASE} /etc/hostname /x\n"
        "ADD https://example.org/a.tar /a.tar\n"
        'ADD ["https://example.org/a b", "/a b"]\n'
        'ADD ["https://example.org/a","/a"]\n'
        f'COPY --from=base ["x","/x"]\n'
        "RUN --mount=type=cache,target=/c --mount=type=tmpfs,target=/t true\n"
    )
    plan = preparer(build).plan(request(build)).details
    assert len(plan["base_images"]) == 2


def test_what_is_checked_is_what_is_rendered(build):
    dockerfile = (
        "# FROM python:latest\n"
        f"  from --platform=linux/amd64 \\\n  {BASE} as Base\r\n"
        "FROM base\n"
        f"RUN --mount=type=bind,from={BASE},target=/b echo --from={BASE}\n"
        "RUN --mount=type=bind,from=BASE,target=/b true\n"
        "COPY --chown=0:0 --from=0 /x /x\n"
        "RUN python3 <<'EOF'\nfrom os import path\n  FROM nothing\nCOPY a b\nEOF\n"
        "COPY <<-EOF /app/x\n\tFROM x \\\n\tEOF\n"
        f"COPY --from={BASE} /etc/hostname /x\n"
    )
    (build.context / "Dockerfile").write_bytes(dockerfile.encode())
    plan = preparer(build).planner.plan(request(build))
    tagged = f"{BASE_REPO}:{BASE_TAG}"
    kept = f"echo --from={BASE}"  # an argument of a command, not an image
    expected = dockerfile.replace(kept, "@").replace(BASE, tagged).replace("@", kept)
    assert plan.rendered_dockerfile == expected
    assert len(plan.base_images) == 3


@pytest.mark.parametrize("start", ["# syntax=", "#!/x\n//syntax = "])
def test_a_pinned_frontend_is_one_of_the_base_images(build, start):
    dockerfile = f"{start}{BASE}\nFROM {BASE}\n"
    (build.context / "Dockerfile").write_text(dockerfile)
    plan = preparer(build).plan(request(build)).details
    assert [base["requested"] for base in plan["base_images"]] == [BASE, BASE]
    preparer(build).build(request(build))
    (body,) = builds_created(build)
    rendered = dockerfile.replace(BASE, f"{BASE_REPO}:{BASE_TAG}")
    assert body["ImageBuild"]["Dockerfile"] == rendered


def test_an_unreadable_mirror_map_is_refused(build, tmp_path):
    harbor = {**build.config["harbor"], "mirror_project": "mirrors"}
    build.config["harbor"] = harbor
    build.config["image_build"]["mirrors"] = str(tmp_path / "mistyped.json")
    with pytest.raises(MolqError, match="mirror map") as caught:
        preparer(build).plan(request(build))
    assert caught.value.kind == "INVALID_INPUT"


def test_a_temporary_read_error_does_not_end_the_wait(build):
    build.build_reads = ["503", "502"]
    assert preparer(build).build(request(build)).reference


def test_a_timeout_says_what_the_last_read_said(build):
    build.build_reads = ["503"] * 1000
    with pytest.raises(MolqError) as caught:
        preparer(build).build(request(build))
    assert caught.value.kind == "IMAGE_BUILD_TIMEOUT"
    assert "HTTP 503" in caught.value.context["last_error"]


def test_a_refused_read_ends_the_wait(build):
    build.build_reads = ["401"]
    with pytest.raises(MolqError) as caught:
        preparer(build).build(request(build))
    assert caught.value.kind == "AUTH_REQUIRED"
    assert build.clock[0] == 0
    assert "receipt" in caught.value.context


def test_the_image_program_needs_no_user_group(build):
    del build.config["user_group"]
    assert preparer(build).plan(request(build)).details["target"]


def test_a_key_that_is_not_valid_builds_nothing(build):
    build.valid = False
    with pytest.raises(MolqError) as caught:
        preparer(build).build(request(build))
    assert caught.value.kind == "PERMISSION_DENIED"
    assert builds_created(build) == []


def test_request_and_context_refusals(build):
    cases = [
        request(build, profile={"context": str(build.context), "family": "Bad"}),
        request(build, profile={"context": "rel", "family": "tiny"}),
        request(
            build,
            profile={"context": str(build.context), "family": "tiny", "x": 1},
        ),
    ]
    for item in cases:
        with pytest.raises(MolqError) as caught:
            preparer(build).plan(item)
        assert caught.value.kind == "INVALID_INPUT"
    (build.context / ".env").write_text("SECRET=1")
    with pytest.raises(MolqError) as caught:
        preparer(build).plan(request(build))
    assert "private material" in str(caught.value)


def test_existing_target_without_build_evidence_is_refused(build):
    target, _ = expected_target(build)
    repo, tag = target.rsplit(":", 1)
    build.tag(repo, tag, "sha256:" + "e" * 64)
    with pytest.raises(MolqError) as caught:
        preparer(build).build(request(build))
    assert "already exists" in str(caught.value)
    assert builds_created(build) == []


def test_owner_mismatch_creates_nothing(build):
    build.username = "someone-else"
    with pytest.raises(MolqError) as caught:
        preparer(build).build(request(build))
    assert caught.value.kind == "PERMISSION_DENIED"
    assert builds_created(build) == []


def test_unknown_create_outcome_is_reconciled_by_name(build):
    build.build_mode = "drop"
    with pytest.raises(MolqError) as caught:
        preparer(build).build(request(build))
    assert caught.value.kind == "OUTCOME_UNKNOWN"
    build.build_mode = None
    image = preparer(build).build(request(build))
    assert len(builds_created(build)) == 1
    assert image.details["reused_build"] is True

    assert "receipt" in caught.value.context


def test_a_creation_that_was_not_sent_is_simply_repeated(build, monkeypatch):
    """Not even the list that proves it answers while Lavas is down."""
    real, down = Lavas.post, []

    def post(self, body):
        if body["Action"] == "CreateImageBuild":
            down.append(True)
        if down:
            raise unsent()
        return real(self, body)

    monkeypatch.setattr(Lavas, "post", post)
    with pytest.raises(MolqError) as caught:
        preparer(build).build(request(build))
    assert caught.value.kind == "IMAGE_BACKEND_UNAVAILABLE"
    monkeypatch.setattr(Lavas, "post", real)
    assert preparer(build).build(request(build)).reference
    assert len(builds_created(build)) == 1


def test_a_refusal_is_repeated_once_lavas_lists_no_such_build(build, monkeypatch):
    build.build_mode = "reject"
    real = Lavas.post

    def post(self, body):
        if body["Action"] == "ListImageBuilds" and builds_created(build):
            raise unsent()
        return real(self, body)

    monkeypatch.setattr(Lavas, "post", post)
    with pytest.raises(MolqError):
        preparer(build).build(request(build))
    monkeypatch.setattr(Lavas, "post", real)
    build.build_mode = None
    assert preparer(build).build(request(build)).reference


def test_a_creation_nobody_can_judge_names_its_receipt(build):
    build.build_mode = "drop"
    with pytest.raises(MolqError):
        preparer(build).build(request(build))
    build.builds.clear()
    with pytest.raises(MolqError) as caught:
        preparer(build).build(request(build))
    assert caught.value.kind == "OUTCOME_UNKNOWN"
    assert Path(caught.value.context["receipt"]).is_file()


@pytest.mark.parametrize("mode", ["reject", "insufficient"])
def test_rejected_create_is_recorded_and_retried(build, mode):
    build.build_mode = mode
    with pytest.raises(MolqError) as caught:
        preparer(build).build(request(build))
    assert caught.value.kind == "IMAGE_BUILD_REJECTED"
    assert caught.value.outcome == "not_applied"
    (receipt,) = build.receipts.rglob("receipt.json")
    assert json.loads(receipt.read_text())["state"] == "rejected_before_create"
    build.build_mode = None
    assert preparer(build).build(request(build)).reference
    assert len(builds_created(build)) == 2


def test_the_config_must_describe_builds(build):
    del build.config["image_build"]
    with pytest.raises(MolqError, match="image_build"):
        preparer(build).plan(request(build))


def test_the_program_answers_molq_image(build):
    """The CLI checks each answer against the contract; see cmd/molq/image.go."""

    def ask(verb, **fields):
        done = subprocess.run(
            [sys.executable, "-m", "molq.lavas.image", verb],
            input=json.dumps({"config": build.config, **fields}).encode(),
            capture_output=True,
            check=True,
            timeout=30,
        )
        return json.loads(done.stdout)

    profile = {"context": str(build.context), "family": "tiny"}
    plan = ask("plan", profile=profile)["result"]
    assert plan["details"]["target"] == expected_target(build)[0]
    tagged = f"{BASE_REPO}:{BASE_TAG}"
    resolved = ask("resolve", reference=tagged)["result"]
    assert resolved["reference"] == f"{tagged}@{BASE_DIGEST}"
    assert ask("dance", profile=profile)["error"]["kind"] == "INVALID_INPUT"
