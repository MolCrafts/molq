"""``molq image`` runs the image program of a cluster where the user is."""

from __future__ import annotations

import json
import os
import subprocess
import sys

import pytest

from molq import Molq
from molq.client.binary import executable

DIGEST = "sha256:" + "a" * 64
PROGRAM = """
import sys
from molq.errors import MolqError
from molq.image import ImageBuilder, ImagePlan, PreparedImage, main

class Images(ImageBuilder):
    def plan(self, request):
        print("noise")
        return ImagePlan({"profile": request.profile, "config": self.config})

    def build(self, request):
        if request.profile.get("bad"):
            raise MolqError("INVALID_INPUT", "no such family", family="x")
        name = "r.io/me/x:1" if request.profile.get("tag") else "r.io/me/x:1@DIGEST"
        return PreparedImage(name, {"lock": request.lock})

main(Images)
""".replace("DIGEST", DIGEST)

pytestmark = pytest.mark.skipif(os.name == "nt", reason="POSIX programs")


@pytest.fixture
def image(tmp_path):
    (tmp_path / "images.py").write_text(PROGRAM)
    registry = tmp_path / "registry.db"
    with Molq(registry=registry) as mq:
        mq.clusters.register(name="plain", scheduler="shell")
        mq.clusters.register(
            name="box",
            scheduler="shell",
            image={
                "command": [sys.executable, str(tmp_path / "images.py")],
                "config": {"a": 1},
            },
        )

    def run(*arguments):
        done = subprocess.run(
            [executable(), "image", *arguments, "--registry", str(registry)],
            capture_output=True,
            timeout=30,
        )
        answer = json.loads(done.stdout)
        return done.returncode, answer.get("result", answer)

    return run


def test_plan_and_build(image):
    code, plan = image("plan", "box", "--profile", '{"family": "f"}')
    assert (code, plan) == (
        0,
        {"details": {"profile": {"family": "f"}, "config": {"a": 1}}},
    )
    code, built = image("build", "box", "--profile", "{}", "--lock", '{"b": 2}')
    assert (code, built["reference"]) == (0, "r.io/me/x:1@" + DIGEST)
    assert built["details"] == {"lock": {"b": 2}}


@pytest.mark.parametrize(
    ("arguments", "kind"),
    [
        (("build", "box", "--profile", '{"tag": true}'), "IMAGE_REFERENCE_INVALID"),
        (("build", "box", "--profile", '{"bad": true}'), "INVALID_INPUT"),
        (("build", "box", "--profile", "[]"), "INVALID_INPUT"),
        (("resolve", "box", "r.io/me/x:1"), "IMAGE_RESOLVE_UNSUPPORTED"),
        (("plan", "plain", "--profile", "{}"), "INVALID_INPUT"),
        (("dance", "box"), "INVALID_INPUT"),
    ],
)
def test_failures(image, arguments, kind):
    code, answer = image(*arguments)
    assert code != 0 and answer["error"]["data"]["kind"] == kind
