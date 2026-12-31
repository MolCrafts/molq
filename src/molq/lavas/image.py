"""Lavas images for ``molq image``: content-addressed builds through ImageBuild.

A cluster definition names it as ``"image": {"command": ["<python>", "-m",
"molq.lavas.image"], "config": {...}}``; the config is the same as for the
devbox, with ``image_build``. It follows willmat-pipeline ``images/build.py``
rule for rule:

- the build context is ordinary, unlinked files with no private material and
  a ``Dockerfile``; every external ``FROM`` is pinned by digest;
- each pinned base must be on the internal Harbor (an alias is rewritten),
  is replaced by its verified willmat mirror when one is configured, and is
  rendered as a ``repo:tag`` the build API accepts, after Harbor confirms the
  tag still names the pinned digest (``resolve_build_base``,
  ``render_backend_dockerfile``);
- the target is ``<harbor>/<prefix>-<family>:pipeline-<context digest[:16]>``
  where the context digest is the SHA-256 of the sorted file-digest map; the
  build key is the SHA-256 of the target and the build name
  ``wm-image-<family[:24]>-<build key[:16]>``;
- a receipt per build key, under a file lock that is held until the build ends,
  makes a repeated or concurrent call reuse the same ImageBuild; an ImageBuild with the same name
  and target is adopted; an existing target without such evidence is refused
  rather than overwritten;
- the build is polled to a terminal state (cancelled when its wait expires, and
  then built anew by the next call),
  the bases are checked again before the image is approved
  (``check_build_bases``), and the pushed digest is read from Harbor.

Only the rendered Dockerfile reaches Lavas (``CreateImageBuild`` carries no
build context), so local ``COPY``/``ADD`` sources are refused.

A **private target project** (anonymous Harbor reads answer 401/403) is
supported with ``image_build.digest_from_build_log``, following wisehub's
convention on this deployment: whether the target exists is decided by
ImageBuild records and receipts instead of Harbor, the build log may show the
outcome before Lavas does, the pushed digest is parsed strictly from the log,
and the digest the tag finally names is confirmed by a resolve probe
(:mod:`molq.lavas.image_build`). willmat reads the target from Harbor instead.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any, NoReturn

from molq.errors import MolqError
from molq.image import ImageBuilder, ImagePlan, ImageRequest, PreparedImage, main
from molq.lavas import request as wire
from molq.lavas.config import BuildSettings, LavasConfig
from molq.lavas.failures import UNAVAILABLE, detail, refused, unavailable, why
from molq.lavas.files import locked, patience
from molq.lavas.harbor import Harbor, Refused, parse
from molq.lavas.http import HTTPFailure, NotSent, Uncertain
from molq.lavas.image_build import ImageBuilds, log_outcome, pushed_digest
from molq.lavas.image_context import snapshot
from molq.lavas.image_plan import BuildPlan, Planner
from molq.lavas.image_receipt import Receipt

_DENIED = {401, 403}


class LavasImageBuilder(ImageBuilder):
    """Build digest-addressed images with Lavas ImageBuild.

    ``ImageRequest`` fields:

    - ``profile``: ``{"context": "<absolute directory with a Dockerfile>",
      "family": "<image family, [a-z0-9][a-z0-9-]{0,48}>"}``; nothing else.
    - ``lock``: optional ``details`` of an earlier :class:`PreparedImage`;
      when its target and context digest match and Harbor still maps the
      target tag to its digest, that image is returned without any build.

    Args:
        config: Lavas settings with an ``image_build`` section.
        sleep: Waits between build polls (tests replace it).
        clock: Monotonic clock of the build deadline.
    """

    def __init__(
        self,
        config: Mapping[str, Any],
        *,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        super().__init__(config)
        self.settings = LavasConfig.parse(config)
        self.sleep = sleep
        self.clock = clock
        self.harbor = Harbor(self.settings)

    def _configured(self) -> BuildSettings:
        if self.settings.image_build is None:
            raise refused("the image config has no image_build section")
        return self.settings.image_build

    # -- plan ---------------------------------------------------------------------

    def plan(self, request: ImageRequest) -> ImagePlan:
        """Resolve the target and every base without building or writing."""
        plan = Planner(self._configured(), self.harbor).plan(request)
        readable, existing = self._target(plan)
        details = {
            **plan.public(),
            "target_readable": readable,
            "target_digest": existing,
            "receipt": Receipt(Path(plan.receipt_dir)).read(),
        }
        return ImagePlan(details=details)

    def _target(self, plan: BuildPlan) -> tuple[bool, str | None]:
        """``(readable, digest)`` of the target tag in Harbor.

        A 401/403 answer means a private project: with
        ``digest_from_build_log`` it is ``(False, None)``, otherwise an error.
        """
        try:
            return True, self.harbor.digest(parse(plan.target))
        except (HTTPFailure, NotSent, Uncertain) as error:
            denied = isinstance(error, HTTPFailure) and error.status in _DENIED
            if denied and self._configured().digest_from_build_log:
                return False, None
            raise unavailable(
                "Harbor target lookup failed", detail=detail(error)
            ) from None

    # -- resolve -------------------------------------------------------------------

    def resolve(self, reference: str) -> PreparedImage:
        """The digest a Harbor tag names now, read with the user's own account.

        A public tag is read from Harbor anonymously. A tag in a private
        project (Harbor answers 401/403) is read by a resolve probe when
        ``image_build.digest_from_build_log`` is set: an ImageBuild ``FROM`` the
        tag that pushes nothing and is cancelled at once; its log names the
        digest the builder resolved. Nothing is built or pushed.

        Raises:
            MolqError: ``INVALID_INPUT`` for a malformed or foreign reference,
                ``IMAGE_DIGEST_UNVERIFIED`` when the probe names no single
                digest, ``IMAGE_BACKEND_UNAVAILABLE`` when Harbor or Lavas
                cannot answer.
        """
        build, harbor = self._configured(), self.harbor
        try:
            parsed = harbor.canonical(reference)
        except Refused as error:
            raise refused(str(error), reference=reference) from None
        if parsed.digest is not None:
            return PreparedImage(
                reference=reference,
                details={"source": "already pinned", "reference": reference},
            )
        tagged = parsed.tagged(str(parsed.tag))
        try:
            digest = harbor.digest(parsed)
        except HTTPFailure as error:
            if error.status not in _DENIED or not build.digest_from_build_log:
                raise unavailable(
                    "Harbor tag lookup failed", detail=detail(error)
                ) from None
        except (NotSent, Uncertain) as error:
            raise unavailable(
                "Harbor tag lookup failed", detail=detail(error)
            ) from None
        else:
            if digest is None:
                raise refused("Harbor has no such tag", reference=tagged)
            return PreparedImage(
                reference=f"{tagged}@{digest}",
                details={"source": "harbor", "reference": tagged, "digest": digest},
            )
        lavas = ImageBuilds(self.settings)
        lavas.require_owner()
        probe = lavas.resolve(
            tagged,
            timeout=build.resolve_timeout_seconds,
            poll=build.poll_seconds,
            sleep=self.sleep,
            clock=self.clock,
        )
        if probe["digest"] is None:
            raise MolqError(
                "IMAGE_DIGEST_UNVERIFIED",
                "the resolve probe did not name one digest for the tag",
                reference=tagged,
                probe_build_id=probe["build_id"],
                probe_cancel_settled=probe["cancel_settled"],
                log_error=probe["log_error"],
            )
        return PreparedImage(
            reference=f"{tagged}@{probe['digest']}",
            details={
                "source": "lavas resolve probe (Harbor read denied)",
                "reference": tagged,
                "digest": probe["digest"],
                "probe": probe,
            },
        )

    # -- build ---------------------------------------------------------------------

    def build(self, request: ImageRequest) -> PreparedImage:
        """Build (or reuse) the image and return its Harbor digest reference."""
        settings = self._configured()
        planner = Planner(settings, self.harbor)
        plan = planner.plan(request)
        if request.lock:
            reused = self._from_lock(plan, request.lock)
            if reused is not None:
                return reused
        lavas = ImageBuilds(self.settings)
        receipt = Receipt(Path(plan.receipt_dir))
        receipt.directory.mkdir(parents=True, exist_ok=True)
        turn = patience(
            "builds this image", settings.timeout_seconds, self.sleep, self.clock
        )
        with locked(receipt.lock, turn):
            receipt.save("plan.json", plan.public())
            lavas.require_owner()
            record = self._resume(lavas, plan, receipt)
            if record is None:
                record = self._start(lavas, plan, receipt)
            if record.get("state") == "SUCCEEDED" and record.get("image"):
                self._unmoved(plan, record["image"], "built")
                return _prepared(record, receipt)
            record = self._wait(lavas, plan, record, receipt)
            return self._approve(lavas, planner, plan, record, receipt)

    def _unmoved(self, plan: BuildPlan, image: str, what: str) -> bool:
        """Whether Harbor confirms that the target tag still names ``image``.

        ``False`` means that it does not show the target; a moved tag raises.
        """
        readable, current = self._target(plan)
        if readable and current != image.rsplit("@", 1)[1]:
            raise MolqError(
                "IMAGE_TARGET_CHANGED",
                f"Harbor no longer maps the {what} target tag to the {what} digest",
                target=plan.target,
                actual=current,
                expected=image,
            )
        return readable

    def _from_lock(
        self, plan: BuildPlan, lock: Mapping[str, Any]
    ) -> PreparedImage | None:
        if (
            lock.get("target") != plan.target
            or lock.get("context_sha256") != plan.context_sha256
        ):
            raise refused(
                "ImageRequest.lock was prepared from another context or target",
                target=plan.target,
                locked=lock.get("target"),
            )
        image = lock.get("image")
        if not isinstance(image, str) or "@sha256:" not in image:
            return None
        details = {**lock, "reused_lock": True}
        if not self._unmoved(plan, image, "locked"):
            # Private target: the build receipt is the only evidence.
            record = Receipt(Path(plan.receipt_dir)).read() or {}
            if record.get("image") != image:
                return None
            details["target_check"] = "receipt"
        return PreparedImage(reference=_named(plan.target, image), details=details)

    # -- the one ImageBuild of a build key --------------------------------------------

    def _matching(
        self, lavas: ImageBuilds, plan: BuildPlan, receipt: Receipt
    ) -> list[dict[str, Any]]:
        given_up = receipt.given_up()
        found = lavas.matching(plan.name, plan.target)
        return [row for row in found if row["id"] not in given_up]

    def _resume(
        self, lavas: ImageBuilds, plan: BuildPlan, receipt: Receipt
    ) -> dict[str, Any] | None:
        """The build that the receipt remembers, or ``None`` to start one."""
        record = receipt.read()
        if record is None:
            return None
        if not record.get("id") and record.get("state") == "rejected_before_create":
            receipt.set_aside("rejected")
            return None
        if (
            record.get("target") != plan.target
            or record.get("context_sha256") != plan.context_sha256
        ):
            raise refused("local build identity mismatch", receipt=str(receipt.path))
        if not record.get("id"):
            return self._find_requested(lavas, plan, record, receipt)
        if record.get("cancel_requested"):
            return self._after_cancel(lavas, plan, record, receipt)
        return {**record, "reused_build": True}

    def _find_requested(
        self,
        lavas: ImageBuilds,
        plan: BuildPlan,
        record: dict[str, Any],
        receipt: Receipt,
    ) -> dict[str, Any] | None:
        """The build of a creation whose answer never came."""
        matching = self._matching(lavas, plan, receipt)
        if len(matching) == 1:
            record = {**record, "id": matching[0]["id"], "reused_build": True}
            receipt.write(record)
            return record
        if not matching and record.get("refused"):
            receipt.set_aside("rejected")
            return None
        raise MolqError(
            "OUTCOME_UNKNOWN",
            "previous build creation outcome ambiguous: Lavas lists "
            f"{len(matching)} builds of this name; delete the receipt once you know "
            "that none of them runs",
            outcome="unknown",
            name=plan.name,
            matches=len(matching),
            receipt=str(receipt.path),
        )

    def _after_cancel(
        self,
        lavas: ImageBuilds,
        plan: BuildPlan,
        record: dict[str, Any],
        receipt: Receipt,
    ) -> dict[str, Any] | None:
        """``None`` once the build that molq cancelled is over without an image."""
        listed = lavas.matching(plan.name, plan.target)
        states = {row["id"]: row["state"] for row in listed}
        state = states.get(record["id"], "DELETED")
        if state not in {"SUCCEEDED", "DELETED"}:
            poll = self._configured().poll_seconds
            state = lavas.settle(record["id"], poll=poll, sleep=self.sleep)
        if state is None:
            raise unavailable(
                "the build that molq cancelled has not ended yet; try again later",
                build_id=record["id"],
                receipt=str(receipt.path),
            )
        if state != "SUCCEEDED":
            receipt.set_aside("cancelled")
            return None
        kept = {k: v for k, v in record.items() if k != "cancel_requested"}
        receipt.write(kept)
        return {**kept, "reused_build": True}

    def _start(
        self, lavas: ImageBuilds, plan: BuildPlan, receipt: Receipt
    ) -> dict[str, Any]:
        """Adopt the build that Lavas already has, or create it."""
        record: dict[str, Any] = {
            "target": plan.target,
            "tag": plan.tag,
            "context_sha256": plan.context_sha256,
            "family": plan.family,
            "name": plan.name,
            "build_key": plan.build_key,
            "base_images": plan.base_images,
            "rendered_dockerfile_sha256": plan.rendered_dockerfile_sha256,
        }
        matching = self._matching(lavas, plan, receipt)
        if len(matching) > 1:
            raise refused("ambiguous existing image builds", name=plan.name)
        if matching:
            record = {**record, "id": matching[0]["id"], "reused_build": True}
            receipt.write(record)
            return record
        readable, existing = self._target(plan)
        if existing is not None:
            raise refused(
                "immutable target already exists; inspect/reuse its digest instead "
                "of overwriting",
                target=plan.target,
                digest=existing,
            )
        if not readable:
            record["target_check"] = (
                "Harbor read denied (private project); ImageBuild records and "
                "receipts decide whether the target exists"
            )
        if snapshot(Path(plan.context)) != plan.files:
            raise refused("build context changed after preparation")
        return self._create(lavas, plan, record, receipt)

    def _create(
        self,
        lavas: ImageBuilds,
        plan: BuildPlan,
        record: dict[str, Any],
        receipt: Receipt,
    ) -> dict[str, Any]:
        build = self._configured()
        body = wire.create_image_build(
            name=plan.name,
            target=plan.target,
            dockerfile=plan.rendered_dockerfile,
            cpu=build.cpu,
            memory_gib=build.memory_gib,
            resource_groups=list(build.resource_groups),
            labels={
                "owner": self.settings.owner,
                "managed-by": "molq",
                "purpose": "molq-image",
                "molq-image-family": plan.family,
            },
            comment="molq lavas image preparer: content-addressed build of "
            f"{plan.family} (context {plan.context_sha256[:16]})",
        )
        (receipt.directory / "Dockerfile.lavas").write_text(plan.rendered_dockerfile)
        receipt.save("spec.json", body)
        requested = {**record, "state": "create_requested"}
        receipt.write(requested)
        try:
            created = lavas.create(body)
        except MolqError as error:
            if error.outcome == "not_applied":
                # Refused; only a list without the build proves that there is none.
                absent = error.kind in {UNAVAILABLE, "AUTH_REQUIRED"} or (
                    not lavas.matching(plan.name, plan.target, quiet=True)
                )
                rejected = {"state": "rejected_before_create", "error": error.kind}
                receipt.write(
                    {**requested, **(rejected if absent else {"refused": error.kind})}
                )
            error.context = {**error.context, "receipt": str(receipt.path)}
            raise
        record = {**record, "id": created["id"]}
        receipt.write(record)
        return record

    # -- its end -------------------------------------------------------------------

    def _read(
        self, lavas: ImageBuilds, record: dict[str, Any], receipt: Receipt
    ) -> tuple[dict[str, Any] | None, str | None]:
        """The build, or why it cannot be read just now."""
        try:
            return lavas.get(record["id"]), None
        except MolqError as error:
            if error.kind == UNAVAILABLE:
                return None, why(error)
            context = {**error.context, "build_id": record["id"]}
            raise MolqError(
                error.kind,
                str(error),
                outcome="applied",
                receipt=str(receipt.path),
                **context,
            ) from None

    def _wait(
        self,
        lavas: ImageBuilds,
        plan: BuildPlan,
        record: dict[str, Any],
        receipt: Receipt,
    ) -> dict[str, Any]:
        """Poll the build to a terminal state (willmat ``--wait``)."""
        build = self._configured()
        deadline = self.clock() + build.timeout_seconds
        while True:
            row, problem = self._read(lavas, record, receipt)
            if row is not None:
                seen, problem = self._seen(lavas, plan, row)
                record = {**record, **seen}
                receipt.write(record)
                if record["state"] in wire.BUILD_TERMINAL:
                    return record
            if self.clock() >= deadline:
                self._give_up(lavas, record, receipt, problem)
            self.sleep(min(build.poll_seconds, max(0.0, deadline - self.clock())))

    def _seen(
        self, lavas: ImageBuilds, plan: BuildPlan, row: dict[str, Any]
    ) -> tuple[dict[str, Any], str | None]:
        """What Lavas and the build log say of the build, and what went wrong."""
        seen = {
            "state": row["state"],
            "remote_state": "IMAGE_BUILD_STATE_" + row["state"],
            "namespace": row["namespace"],
        }
        if (
            row["state"] in wire.BUILD_TERMINAL
            or not self._configured().digest_from_build_log
        ):
            return seen, None
        try:
            text, _ = lavas.logs(row["id"], row["namespace"])
        except MolqError as error:
            return seen, why(error)
        outcome = log_outcome(text, plan.target)
        if outcome is None:
            return seen, None
        # Lavas lags behind its build log (wisehub, observed live).
        return {**seen, "state": outcome, "state_source": "build log"}, None

    def _give_up(
        self,
        lavas: ImageBuilds,
        record: dict[str, Any],
        receipt: Receipt,
        problem: str | None,
    ) -> NoReturn:
        cancelled = False
        if not record.get("reused_build"):
            # Written first: a cancelled build must never pass for a failed one.
            receipt.write({**record, "cancel_requested": True})
            cancelled = lavas.cancel(record["id"])
            if not cancelled:
                receipt.write(record)
        raise MolqError(
            "IMAGE_BUILD_TIMEOUT",
            "image build exceeded its bounded wait"
            + ("; cancellation requested" if cancelled else ""),
            outcome="applied",
            build_id=record["id"],
            state=record.get("state"),
            last_error=problem,
            receipt=str(receipt.path),
        )

    def _approve(
        self,
        lavas: ImageBuilds,
        planner: Planner,
        plan: BuildPlan,
        record: dict[str, Any],
        receipt: Receipt,
    ) -> PreparedImage:
        text, logs, problem = "", None, None
        try:
            text, raw = lavas.logs(record["id"], record.get("namespace") or "")
            logs = str(receipt.save("logs.json", raw))
        except MolqError as error:
            problem = why(error)
        if record["state"] != "SUCCEEDED":
            raise MolqError(
                "IMAGE_BUILD_FAILED",
                f"Lavas image build ended {record['state']}",
                outcome="applied",
                build_id=record["id"],
                state=record["state"],
                receipt=str(receipt.path),
                logs=logs,
                logs_error=problem,
            )
        planner.check_bases(record.get("base_images") or [])
        record = {**record, "pushed_digest": pushed_digest(text, plan.target)}
        readable, digest = self._target(plan)
        if readable:
            record["digest_source"] = "Harbor artifact of the target tag"
        else:
            record, digest = self._private_digest(lavas, plan, record, receipt, problem)
        if digest is None:
            raise MolqError(
                "OUTCOME_UNKNOWN",
                "image build succeeded but Harbor does not list its target",
                outcome="unknown",
                build_id=record["id"],
                target=plan.target,
            )
        image = parse(plan.target).pinned(digest)
        catalog = {"image": image, "tags": [plan.tag]}  # an entry of willmat's
        record = {**record, "image": image, "catalog_entry": catalog}
        receipt.write(record)
        return _prepared(record, receipt)

    def _private_digest(
        self,
        lavas: ImageBuilds,
        plan: BuildPlan,
        record: dict[str, Any],
        receipt: Receipt,
        problem: str | None,
    ) -> tuple[dict[str, Any], str]:
        """Digest of a target Harbor will not show: build log, then resolve probe."""
        where = {"build_id": record["id"], "receipt": str(receipt.path)}
        if problem is not None:
            raise MolqError(
                UNAVAILABLE,
                "the build log, which names the pushed digest, could not be read",
                outcome="applied",
                detail=problem,
                **where,
            )
        if record["pushed_digest"] is None:
            receipt.write(record)
            raise MolqError(
                "IMAGE_DIGEST_UNVERIFIED",
                "the build log names no single pushed digest for the target",
                outcome="applied",
                target=plan.target,
                **where,
            )
        build = self._configured()
        probe = lavas.resolve(
            plan.target,
            timeout=build.resolve_timeout_seconds,
            poll=build.poll_seconds,
            sleep=self.sleep,
            clock=self.clock,
        )
        record = {**record, "resolve_probe": probe}
        if probe["digest"] is None:
            receipt.write(record)
            raise MolqError(
                "IMAGE_DIGEST_UNVERIFIED",
                "the resolve probe did not name one digest for the target tag",
                outcome="applied",
                probe_build_id=probe["build_id"],
                probe_cancel_settled=probe["cancel_settled"],
                log_error=probe["log_error"],
                **where,
            )
        source = (
            f"Lavas builder resolve of {plan.target} (probe "
            f"{probe['build_id']}); Harbor read denied, not checked against Harbor; "
            f"pushed digest {record['pushed_digest']} from build {record['id']} log"
        )
        return {**record, "digest_source": source}, str(probe["digest"])


# -- results -----------------------------------------------------------------------


def _named(target: str, image: str) -> str:
    """``repo:tag@digest``: Lavas pulls by tag, and molq checks the digest."""
    return target + "@" + image.rsplit("@", 1)[1]


def _prepared(record: dict[str, Any], receipt: Receipt) -> PreparedImage:
    details = {
        key: record[key]
        for key in (
            "image",
            "target",
            "tag",
            "context_sha256",
            "rendered_dockerfile_sha256",
            "base_images",
            "family",
            "name",
            "build_key",
            "state",
            "reused_build",
            "digest_source",
            "pushed_digest",
            "resolve_probe",
            "target_check",
        )
        if key in record
    }
    details["build_id"] = record.get("id")
    details["receipt"] = str(receipt.path)
    return PreparedImage(
        reference=_named(record["target"], record["image"]), details=details
    )


if __name__ == "__main__":
    main(LavasImageBuilder)
