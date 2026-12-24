"""Client-side image preparation hook: discovery and digest checks."""

import textwrap

import pytest

from molq.errors import MolqError
from molq.image import (
    ImagePlan,
    ImagePreparer,
    ImageRequest,
    PreparedImage,
    available_preparers,
    get_preparer,
    plan_image,
    prepare_image,
    validate_reference,
)

DIGEST = "harbor.will/wise/compute@sha256:" + "a" * 64

PREPARERS = """
from molq.image import ImagePlan, ImagePreparer, PreparedImage


class Good(ImagePreparer):
    def plan(self, request):
        return ImagePlan(
            details={"build_request": {"target": request.target}},
        )

    def prepare(self, request):
        return PreparedImage(
            reference="harbor.will/wise/compute@sha256:" + "a" * 64,
            details={"receipt": {"build": "b1"}},
        )


class Tagged(Good):
    def prepare(self, request):
        return PreparedImage(reference="harbor.will/wise/compute:latest")


class Broken(Good):
    def prepare(self, request):
        raise RuntimeError("backend exploded")


class NotAPreparer:
    pass
"""


@pytest.fixture
def preparers(tmp_path, monkeypatch):
    (tmp_path / "fake_preparers.py").write_text(PREPARERS)
    info = tmp_path / "fake_preparers-1.0.dist-info"
    info.mkdir()
    (info / "METADATA").write_text(
        "Metadata-Version: 2.1\nName: fake-preparers\nVersion: 1.0\n"
    )
    (info / "entry_points.txt").write_text(
        textwrap.dedent(
            """\
            [molq.image_preparers]
            good = fake_preparers:Good
            tagged = fake_preparers:Tagged
            broken = fake_preparers:Broken
            bogus = fake_preparers:NotAPreparer
            """
        )
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    return tmp_path


def test_reference_requires_digest():
    assert validate_reference(DIGEST) == DIGEST
    assert validate_reference("localhost:5000/a/b@sha256:" + "0" * 64)
    for bad in (
        "harbor.will/wise/compute:latest",
        "harbor.will/wise/compute@sha256:" + "a" * 63,
        "compute@sha256:" + "a" * 64,
        "harbor.will/wise/compute:v1@sha256:" + "a" * 64,
        None,
    ):
        with pytest.raises(MolqError) as caught:
            validate_reference(bad)
        assert caught.value.kind == "IMAGE_REFERENCE_INVALID"


def test_entry_point_discovery_and_prepare(preparers):
    assert {"good", "tagged", "broken", "bogus"} <= set(available_preparers())
    preparer = get_preparer("good")
    assert isinstance(preparer, ImagePreparer)
    request = ImageRequest(profile={"features": ["python"]}, target="lavas")
    image = prepare_image(request, "good")
    assert isinstance(image, PreparedImage) and image.reference == DIGEST
    plan = plan_image(request, preparer)
    assert isinstance(plan, ImagePlan)
    assert plan.details["build_request"]["target"] == "lavas"


def test_missing_or_invalid_preparers(preparers):
    with pytest.raises(MolqError) as caught:
        get_preparer("absent")
    assert caught.value.kind == "IMAGE_PREPARER_UNAVAILABLE"
    assert "good" in caught.value.context["installed"]
    with pytest.raises(MolqError) as caught:
        get_preparer("bogus")
    assert caught.value.kind == "INVALID_INPUT"
    request = ImageRequest(profile={})
    with pytest.raises(MolqError) as caught:
        prepare_image(request, "tagged")
    assert caught.value.kind == "IMAGE_REFERENCE_INVALID"
    with pytest.raises(RuntimeError, match="backend exploded"):
        prepare_image(request, "broken")
