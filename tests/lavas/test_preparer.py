"""The ``lavas`` image preparer against fake Lavas ImageBuild and Harbor.

Fixtures do not prove real Lavas or Harbor work.
"""

from __future__ import annotations

import hashlib
import json
import subprocess
import sys
from pathlib import Path

import pytest
from fake_lavas import OWNER

from molq.errors import MolqError
from molq.image import ImageRequest
from molq.lavas.image import LavasImageBuilder, context_digest

BASE_REPO = "harbor.will/willmat/base/python"
BASE_DIGEST = "sha256:" + "b" * 64
BASE = f"{BASE_REPO}@{BASE_DIGEST}"
BASE_TAG = "mirror-" + "9" * 64
PREFIX = "personal-tester/molq"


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
    lavas.clock = [0.0]
    return lavas


def preparer(lavas):
    clock = lavas.clock

    def sleep(seconds):
        clock[0] += seconds

    return LavasImageBuilder(lavas.config, sleep=sleep, clock=lambda: clock[0])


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


def test_base_tag_change_is_refused_before_building(build):
    build.tag(BASE_REPO, BASE_TAG, "sha256:" + "c" * 64)
    build.untagged.add(BASE_DIGEST)  # the pinned digest lost its tag
    with pytest.raises(MolqError) as caught:
        preparer(build).plan(request(build))
    assert caught.value.kind == "INVALID_INPUT"  # nothing names the pin now
    # Harbor still lists the pinned digest with the tag, but the tag moved.
    harbor = preparer(build)
    real = harbor._harbor

    def moved(call, what):
        if what == "base check":
            return "sha256:" + "c" * 64
        return real(call, what)

    build.tag(BASE_REPO, BASE_TAG, BASE_DIGEST)
    harbor._harbor = moved
    with pytest.raises(MolqError) as caught:
        harbor.build(request(build))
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
    )
    plan = preparer(build).plan(request(build)).details
    assert len(plan["base_images"]) == 2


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
