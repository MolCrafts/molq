"""Lavas images for ``molq image``: content-addressed builds through ImageBuild.

A cluster definition names it as ``"image": {"command": ["<python>", "-m",
"molq.lavas.image"], "config": {...}}``; the config is the same as for the
devbox, with ``image_build``. It follows willmat-pipeline ``images/build.py``
rule for rule; ``docs/lavas.md`` has the rules and the deviations.

- :mod:`molq.lavas.image_plan` resolves what a build would do,
- :mod:`molq.lavas.image_build` makes the one ImageBuild of a plan,
- :mod:`molq.lavas.build_api` speaks with Lavas ImageBuild.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from molq.image import ImageBuilder, ImagePlan, ImageRequest, PreparedImage, main
from molq.lavas.build_api import ImageBuilds
from molq.lavas.config import LavasConfig, invalid
from molq.lavas.failures import UNAVAILABLE, refused
from molq.lavas.harbor import Harbor
from molq.lavas.image_build import Build
from molq.lavas.image_plan import Planner


class LavasImageBuilder(ImageBuilder):
    """Build digest-addressed images with Lavas ImageBuild.

    ``ImageRequest`` fields:

    - ``profile``: ``{"context": "<absolute directory with a Dockerfile>",
      "family": "<image family, [a-z0-9][a-z0-9-]{0,48}>"}``; nothing else.
    - ``lock``: optional ``details`` of an earlier :class:`PreparedImage`;
      when its target and context digest match and Harbor still maps the
      target tag to its digest, that image is returned without any build.
    """

    def __init__(self, config: Mapping[str, Any]) -> None:
        super().__init__(config)
        parsed = LavasConfig.parse(config)
        if parsed.image_build is None:
            raise invalid("image_build is required to build images")
        self.harbor = Harbor(parsed, UNAVAILABLE)
        self.planner = Planner(parsed.image_build, self.harbor)
        self.builds = ImageBuilds(parsed, parsed.image_build)

    def plan(self, request: ImageRequest) -> ImagePlan:
        """Resolve the target and every base without building or writing."""
        build = Build(self.planner, self.builds, self.planner.plan(request))
        readable, digest = self.planner.tag_digest(build.plan.target)
        return ImagePlan(
            {
                **build.plan.public(),
                "target_readable": readable,
                "target_digest": digest,
                "receipt": build.receipt.read(),
            }
        )

    def build(self, request: ImageRequest) -> PreparedImage:
        """Build (or reuse) the image and return its Harbor digest reference."""
        build = Build(self.planner, self.builds, self.planner.plan(request))
        locked = build.from_lock(request.lock) if request.lock else None
        return locked or build.run()

    def resolve(self, reference: str) -> PreparedImage:
        """The digest a Harbor tag names now, read with the user's own account.

        A public tag is read from Harbor anonymously. A tag in a private
        project (Harbor answers 401/403) is read by a resolve probe when
        ``image_build.digest_from_build_log`` is set: an ImageBuild ``FROM`` the
        tag that pushes nothing and is cancelled at once; its log names the
        digest the builder resolved.

        Raises:
            MolqError: ``INVALID_INPUT`` for a malformed or foreign reference,
                ``IMAGE_DIGEST_UNVERIFIED`` when the probe names no single
                digest, ``IMAGE_BACKEND_UNAVAILABLE`` when Harbor or Lavas
                cannot answer.
        """
        parsed = self.harbor.canonical(reference)
        if parsed.digest is not None:
            return PreparedImage(
                reference, {"source": "already pinned", "reference": reference}
            )
        tagged = parsed.tagged(str(parsed.tag))
        details: dict[str, Any] = {"source": "harbor", "reference": tagged}
        readable, digest = self.planner.tag_digest(tagged)
        if not readable:
            self.builds.lavas.check_owner()
            probe = self.builds.resolve(tagged)
            digest = probe["digest"]
            details["source"] = "lavas resolve probe (Harbor read denied)"
            details["probe"] = probe
        elif digest is None:
            raise refused("Harbor has no such tag", reference=tagged)
        return PreparedImage(f"{tagged}@{digest}", {**details, "digest": digest})


if __name__ == "__main__":
    main(LavasImageBuilder)
