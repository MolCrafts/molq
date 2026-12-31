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


@pytest.mark.parametrize(
    ("ending", "expected"),
    [
        (
            "raise MolqError('INVALID_INPUT', 'bad', path=pathlib.Path('/x'))",
            {"kind": "INVALID_INPUT", "context": {"path": "/x"}},
        ),
        ("return {'jobs': {1, 2}}", {"kind": "OUTCOME_UNKNOWN"}),
        ("return {'jobs': [float('nan')]}", {"kind": "OUTCOME_UNKNOWN"}),
    ],
)
def test_a_program_answers_also_what_json_cannot_hold(ending, expected):
    script = (
        "import pathlib\n"
        "from molq._program import answer\n"
        "from molq.errors import MolqError\n"
        f"def call():\n    {ending}\n"
        "answer(call, uncertain=True)\n"
    )
    done = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, timeout=30
    )
    error = json.loads(done.stdout)["error"]
    assert done.returncode == 0
    assert expected.items() <= error.items()


def test_only_the_answer_reaches_stdout(tmp_path):
    """Commands that a program starts write to the stdout they inherit."""
    script = tmp_path / "noisy.py"
    script.write_text(
        "import os, subprocess\n"
        "from molq.scheduler import main\n"
        "print('imported')\n"
        "class Noisy:\n"
        "    def __init__(self, config): pass\n"
        "    def query(self, ids):\n"
        "        from molq.scheduler import Scheduler\n"
        "        subprocess.run(['echo', 'child'], check=True)\n"
        "        os.write(1, b'raw')\n"
        "        done = Scheduler.run(self, ['id'])\n"
        "        subprocess.run(['echo', 'child'], check=True)\n"
        "        return [{'native_id': done.stdout, 'state': 'running'}]\n"
        "main(Noisy)\n"
    )
    reply = {"returncode": 0, "stdout": "7", "stderr": ""}
    lines = [{"config": {}, "ids": ["7"]}, reply]
    done = subprocess.run(
        [sys.executable, str(script), "query"],
        input="".join(json.dumps(line) + "\n" for line in lines),
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert [json.loads(line) for line in done.stdout.splitlines()] == [
        {"run": {"argv": ["id"]}},
        {"result": {"jobs": [{"native_id": "7", "state": "running"}]}},
    ]
    assert done.stderr.count("child") == 2 and "raw" in done.stderr
