"""Private Harbor target project: build-log digest, resolve probe.

Fixtures do not prove real Lavas or Harbor work.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from test_preparer import (
    BASE,
    BASE_DIGEST,
    BASE_REPO,
    BASE_TAG,
    build,  # noqa: F401  (fixture)
    builds_created,
    preparer,
    request,
)

from molq.errors import MolqError

PRIVATE = "personal-tester"


@pytest.fixture
def private(lavas, tmp_path):
    """Like ``build`` but the target project is private."""
    lavas.tag(BASE_REPO, BASE_TAG, BASE_DIGEST)
    lavas.private.add(PRIVATE)
    lavas.relabel = True
    config = {
        **lavas.config,
        "image_build": {
            "repository_prefix": f"{PRIVATE}/molq",
            "receipts": str(tmp_path / "receipts"),
            "poll_seconds": 1,
            "timeout_seconds": 100,
            "resolve_timeout_seconds": 50,
            "digest_from_build_log": True,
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


def probes(lavas):
    return [
        b
        for b in builds_created(lavas)
        if b["ImageBuild"]["Name"].startswith("molq-resolve-")
    ]


def test_probe_cancel_survives_a_rerun(private):
    private.requeue = True
    image = preparer(private).build(request(private))
    probe = json.loads(Path(image.details["receipt"]).read_text())["resolve_probe"]
    assert probe["cancel_settled"] == "CANCELLED"
    item = private.builds[probe["build_id"]]
    assert item["cancels"] == 2 and item["State"] == "IMAGE_BUILD_STATE_CANCELLED"


def test_plan_reports_an_unreadable_target(private):
    details = preparer(private).plan(request(private)).details
    assert details["target_readable"] is False and details["target_digest"] is None
    assert details["base_images"][0]["digest"] == BASE_DIGEST  # public base


def test_private_build_takes_the_digest_from_log_and_probe(private):
    image = preparer(private).build(request(private))
    target = image.details["target"]
    assert target.startswith(f"harbor.will/{PRIVATE}/molq-tiny:pipeline-")
    repo, tag = target.rsplit(":", 1)
    final = private.registry[repo][tag]
    assert image.reference == f"{target}@{final}"  # the tag's digest, not the push
    assert image.details["pushed_digest"] != final
    assert "resolve" in image.details["digest_source"]
    (probe,) = probes(private)
    assert probe["ImageBuild"]["Dockerfile"] == f"FROM {target}\nRUN exit 1\n"
    (probe_item,) = [
        b for b in private.builds.values() if b["Name"].startswith("molq-resolve-")
    ]
    assert probe_item["State"] == "IMAGE_BUILD_STATE_CANCELLED"
    receipt = json.loads(Path(image.details["receipt"]).read_text())
    assert "private project" in receipt["target_check"]
    # Reuse: the receipt answers; no new build, no new probe.
    again = preparer(private).build(request(private))
    assert again.reference == image.reference
    assert len(builds_created(private)) == 2


def test_private_target_needs_the_opt_in(private):
    private.config["image_build"]["digest_from_build_log"] = False
    with pytest.raises(MolqError) as caught:
        preparer(private).build(request(private))
    assert caught.value.kind == "IMAGE_BACKEND_UNAVAILABLE"
    assert builds_created(private) == []


def test_build_log_outcome_while_lavas_lags(private):
    private.lag = True  # GetImageBuild never leaves ACCEPTED
    image = preparer(private).build(request(private))
    receipt = json.loads(Path(image.details["receipt"]).read_text())
    assert receipt["state_source"] == "build log"
    assert receipt["remote_state"] == "IMAGE_BUILD_STATE_ACCEPTED"


@pytest.mark.parametrize("push_log", [None, "twice"])
def test_absent_or_ambiguous_push_digest_is_refused(private, push_log):
    private.push_log = push_log
    with pytest.raises(MolqError) as caught:
        preparer(private).build(request(private))
    assert caught.value.kind == "IMAGE_DIGEST_UNVERIFIED"
    assert probes(private) == []


def test_resolve_reads_a_private_tag_through_a_probe(private):
    image = preparer(private).build(request(private))
    target = image.details["target"]
    resolved = preparer(private).resolve(target)
    assert resolved.reference == image.reference
    assert resolved.details["source"].startswith("lavas resolve probe")
    assert all(
        b["State"] == "IMAGE_BUILD_STATE_CANCELLED"
        for b in private.builds.values()
        if b["Name"].startswith("molq-resolve-")
    )


def test_resolve_reads_a_public_tag_from_harbor_without_building(build):  # noqa: F811
    before = len(builds_created(build))
    resolved = preparer(build).resolve(f"{BASE_REPO}:{BASE_TAG}")
    assert resolved.reference == f"{BASE_REPO}:{BASE_TAG}@{BASE_DIGEST}"
    assert resolved.details["source"] == "harbor"
    assert len(builds_created(build)) == before
    pinned = f"{BASE_REPO}@{BASE_DIGEST}"
    assert preparer(build).resolve(pinned).reference == pinned


def test_resolve_refuses_a_missing_tag(build):  # noqa: F811
    with pytest.raises(MolqError) as missing:
        preparer(build).resolve(f"{BASE_REPO}:nope")
    assert missing.value.kind == "INVALID_INPUT"


def test_a_log_that_cannot_be_read_is_not_a_log_without_a_digest(private):
    private.log_status = 503
    with pytest.raises(MolqError) as caught:
        preparer(private).build(request(private))
    assert caught.value.kind == "IMAGE_BACKEND_UNAVAILABLE"
    assert "HTTP 503" in caught.value.context["detail"]
    private.log_status = None
    assert preparer(private).build(request(private)).reference
    assert len(builds_created(private)) == 2  # the image and its probe


def test_a_probe_says_that_its_log_cannot_be_read(private):
    target = preparer(private).build(request(private)).details["target"]
    private.log_status = 503
    with pytest.raises(MolqError) as caught:
        preparer(private).resolve(target)
    assert caught.value.kind == "IMAGE_DIGEST_UNVERIFIED"
    assert "HTTP 503" in caught.value.context["log_error"]


def test_a_probe_left_behind_is_cancelled_by_the_next(private, monkeypatch):
    target = preparer(private).build(request(private)).details["target"]
    (first,) = probes(private)
    left = next(
        b for b in private.builds.values() if b["Name"] == first["ImageBuild"]["Name"]
    )
    left["State"] = "IMAGE_BUILD_STATE_PENDING"  # Its program was killed.
    assert preparer(private).resolve(target).reference
    assert left["State"] == "IMAGE_BUILD_STATE_CANCELLED"
    assert len(probes(private)) == 2


@pytest.fixture
def lost_probe(private, monkeypatch):
    """The target is built, and the answer to the probe's creation is lost."""
    target = preparer(private).build(request(private)).details["target"]
    private.build_mode = "drop"
    return private, target


def test_a_probe_created_without_an_answer_is_found_and_settled(lost_probe):
    private, target = lost_probe
    resolved = preparer(private).resolve(target)
    assert resolved.reference.startswith(target + "@sha256:")
    assert len(probes(private)) == 2  # Found by its name, never sent again.
    states = [b["State"] for b in private.builds.values() if "resolve" in b["Name"]]
    assert set(states) == {"IMAGE_BUILD_STATE_CANCELLED"}


def test_a_probe_nobody_finds_is_named(lost_probe, monkeypatch):
    private, target = lost_probe
    monkeypatch.setattr(
        "molq.lavas.image_build.ImageBuilds.matching", lambda *a, **k: []
    )
    with pytest.raises(MolqError) as caught:
        preparer(private).resolve(target)
    assert caught.value.kind == "OUTCOME_UNKNOWN"
    assert caught.value.context["probe"].startswith("molq-resolve-")


def test_a_probe_that_keeps_running_is_reported(private, monkeypatch):
    monkeypatch.setattr(
        "molq.lavas.image_build.ImageBuilds.settle", lambda *a, **k: None
    )
    image = preparer(private).build(request(private))
    assert image.details["resolve_probe"]["cancel_settled"] is None
    assert image.details["resolve_probe"]["name"].startswith("molq-resolve-")
