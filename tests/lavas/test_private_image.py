"""Private Harbor target project: build-log digest, resolve probe, built_images.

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
    RUN,
    build,  # noqa: F401  (fixture)
    builds_created,
    preparer,
    request,
)

from molq.errors import MolqError
from molq.image import plan_image, prepare_image
from molq.lavas import built
from molq.lavas.plugin import LavasPlugin

PRIVATE = "personal-tester"


@pytest.fixture
def private(lavas, tmp_path):
    """Like ``build`` but the target project is private."""
    lavas.tag(BASE_REPO, BASE_TAG, BASE_DIGEST)
    lavas.private.add(PRIVATE)
    lavas.relabel = True
    registry = str(tmp_path / "built-images.json")
    config = {
        **lavas.config,
        "built_images": registry,
        "image_build": {
            "repository_prefix": f"{PRIVATE}/molq",
            "receipts": str(tmp_path / "receipts"),
            "poll_seconds": 1,
            "timeout_seconds": 100,
            "resolve_timeout_seconds": 50,
            "digest_from_build_log": True,
        },
    }
    lavas.private_config = config
    cluster = tmp_path / "cluster.json"
    cluster.write_text(json.dumps({"name": "lavas", "external": {"config": config}}))
    context = tmp_path / "context"
    context.mkdir()
    (context / "Dockerfile").write_text(f"FROM {BASE}\nRUN echo molq > /marker\n")
    lavas.cluster = str(cluster)
    lavas.context = context
    lavas.receipts = tmp_path / "receipts"
    lavas.registry_file = registry
    lavas.clock = [0.0]
    return lavas


def job(image):
    return {
        "resources": {"tasks": 1, "cpus_per_task": 1},
        "scheduling": {},
        "execution": {
            "units": [{"id": "main", "command": {"kind": "argv", "argv": ["true"]}}],
            "plan": {"kind": "unit", "ref": "main"},
            "env": {},
            "container": {"image": image},
        },
    }


def probes(lavas):
    return [
        b
        for b in builds_created(lavas)
        if b["ImageBuild"]["Name"].startswith("molq-resolve-")
    ]


def test_probe_cancel_survives_a_rerun(private):
    private.requeue = True
    image = prepare_image(request(private), preparer(private))
    probe = json.loads(Path(image.details["receipt"]).read_text())["resolve_probe"]
    assert probe["cancel_settled"] == "CANCELLED"
    item = private.builds[probe["build_id"]]
    assert item["cancels"] == 2 and item["State"] == "IMAGE_BUILD_STATE_CANCELLED"


def test_plan_reports_an_unreadable_target(private):
    details = plan_image(request(private), preparer(private)).details
    assert details["target_readable"] is False and details["target_digest"] is None
    assert details["base_images"][0]["digest"] == BASE_DIGEST  # public base


def test_private_build_takes_the_digest_from_log_and_probe(private):
    image = prepare_image(request(private), preparer(private))
    target = image.details["target"]
    assert target.startswith(f"harbor.will/{PRIVATE}/molq-tiny:pipeline-")
    repo, tag = target.rsplit(":", 1)
    final = private.registry[repo][tag]
    assert image.reference == f"{repo}@{final}"  # the tag's digest, not the push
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
    entry = built.load(private.registry_file)[image.reference]
    assert entry["tag"] == target and entry["build_id"] == image.details["build_id"]
    # Reuse: the receipt answers; no new build, no new probe.
    again = prepare_image(request(private), preparer(private))
    assert again.reference == image.reference
    assert len(builds_created(private)) == 2
    # The Scheduler names the private tag from built_images and records that
    # its check relies on the build receipt.
    plugin = LavasPlugin(private.private_config)
    directory = f"{private.shared}/project/.molq/jobs/{RUN}"
    plugin.submit(job(image.reference), directory, "true\n", None)
    assert private.templates[f"molq-{RUN}"]["Spec"]["Image"] == target
    record = json.loads((Path(directory) / ".molq-lavas-submit.json").read_text())
    assert record["image"]["source"] == "built_images"
    assert "relies on build receipt" in record["image"]["check"]


def test_scheduler_refuses_a_private_image_its_receipt_does_not_confirm(private):
    image = prepare_image(request(private), preparer(private))
    receipt = Path(image.details["receipt"])
    record = json.loads(receipt.read_text())
    receipt.write_text(json.dumps({**record, "image": record["image"][:-1] + "0"}))
    plugin = LavasPlugin(private.private_config)
    directory = f"{private.shared}/project/.molq/jobs/{RUN}"
    with pytest.raises(MolqError) as caught:
        plugin.submit(job(image.reference), directory, "true\n", None)
    assert caught.value.kind == "SUBMISSION_REJECTED"
    assert f"molq-{RUN}" not in private.templates


def test_private_target_needs_the_opt_in(private):
    document = json.loads(Path(private.cluster).read_text())
    document["external"]["config"]["image_build"]["digest_from_build_log"] = False
    Path(private.cluster).write_text(json.dumps(document))
    with pytest.raises(MolqError) as caught:
        prepare_image(request(private), preparer(private))
    assert caught.value.kind == "IMAGE_BACKEND_UNAVAILABLE"
    assert builds_created(private) == []


def test_build_log_outcome_while_lavas_lags(private):
    private.lag = True  # GetImageBuild never leaves ACCEPTED
    image = prepare_image(request(private), preparer(private))
    receipt = json.loads(Path(image.details["receipt"]).read_text())
    assert receipt["state_source"] == "build log"
    assert receipt["remote_state"] == "IMAGE_BUILD_STATE_ACCEPTED"


@pytest.mark.parametrize("push_log", [None, "twice"])
def test_absent_or_ambiguous_push_digest_is_refused(private, push_log):
    private.push_log = push_log
    with pytest.raises(MolqError) as caught:
        prepare_image(request(private), preparer(private))
    assert caught.value.kind == "IMAGE_DIGEST_UNVERIFIED"
    assert probes(private) == []
    assert not Path(private.registry_file).exists()


def test_public_built_image_is_checked_against_harbor(build):  # noqa: F811
    """A built_images entry in a readable project is still checked by Harbor."""
    registry = str(Path(build.cluster).parent / "built-images.json")
    image = prepare_image(request(build), preparer(build))
    target = image.details["target"]
    built.record(registry, image.reference, {"tag": target})
    plugin = LavasPlugin({**build.config, "built_images": registry})
    repo, tag = target.rsplit(":", 1)
    build.tag(repo, tag, "sha256:" + "e" * 64)
    directory = f"{build.shared}/project/.molq/jobs/{RUN}"
    with pytest.raises(MolqError) as caught:
        plugin.submit(job(image.reference), directory, "true\n", None)
    assert caught.value.kind == "SUBMISSION_REJECTED"


def test_registry_entries_never_change(tmp_path):
    path = str(tmp_path / "b.json")
    ref = "harbor.will/p/r@sha256:" + "a" * 64
    built.record(path, ref, {"tag": "harbor.will/p/r:pipeline-1"})
    built.record(path, ref, {"tag": "harbor.will/p/r:pipeline-1", "note": 1})
    with pytest.raises(built.Invalid):
        built.record(path, ref, {"tag": "harbor.will/p/r:pipeline-2"})
    with pytest.raises(built.Invalid):
        built.record(path, ref.replace("p/r@", "p/x@"), {"tag": "harbor.will/p/r:t"})


def test_resolve_reads_a_private_tag_through_a_probe(private):
    from molq.image import resolve_image

    image = prepare_image(request(private), preparer(private))
    target = image.details["target"]
    resolved = resolve_image(target, preparer(private), "lavas")
    assert resolved.reference == image.reference
    assert resolved.details["source"].startswith("lavas resolve probe")
    assert all(
        b["State"] == "IMAGE_BUILD_STATE_CANCELLED"
        for b in private.builds.values()
        if b["Name"].startswith("molq-resolve-")
    )


def test_resolve_reads_a_public_tag_from_harbor_without_building(build):  # noqa: F811
    from molq.image import resolve_image

    before = len(builds_created(build))
    resolved = resolve_image(f"{BASE_REPO}:{BASE_TAG}", preparer(build))
    assert resolved.reference == f"{BASE_REPO}@{BASE_DIGEST}"
    assert resolved.details["source"] == "harbor"
    assert len(builds_created(build)) == before
    pinned = f"{BASE_REPO}@{BASE_DIGEST}"
    assert resolve_image(pinned, "no-such-preparer").reference == pinned


def test_resolve_refuses_a_missing_tag_and_another_cluster(build):  # noqa: F811
    from molq.image import resolve_image

    with pytest.raises(MolqError) as missing:
        resolve_image(f"{BASE_REPO}:nope", preparer(build))
    assert missing.value.kind == "INVALID_INPUT"
    with pytest.raises(MolqError) as other:
        resolve_image(f"{BASE_REPO}:{BASE_TAG}", preparer(build), "elsewhere")
    assert other.value.kind == "INVALID_INPUT"


def test_molq_image_cli_reports_results_and_errors(build, capsys, monkeypatch):  # noqa: F811
    from molq import image_cli

    monkeypatch.setattr(
        image_cli,
        "resolve_image",
        lambda ref, prep, target: __import__(
            "molq.image", fromlist=["PreparedImage"]
        ).PreparedImage(
            reference=f"{BASE_REPO}@{BASE_DIGEST}", details={"source": "test"}
        ),
    )
    image_cli.main(
        ["resolve", "--preparer", "lavas", "--reference", f"{BASE_REPO}:{BASE_TAG}"]
    )
    assert (
        json.loads(capsys.readouterr().out)["result"]["reference"]
        == f"{BASE_REPO}@{BASE_DIGEST}"
    )
    with pytest.raises(SystemExit):
        image_cli.main(["plan", "--preparer", "no-such", "--profile", "[]"])
    assert json.loads(capsys.readouterr().out)["error"]["kind"] == "INVALID_INPUT"
