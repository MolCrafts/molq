"""The one ImageBuild of a plan: found again, created, awaited and approved.

A receipt per build key, under a file lock that is held until the build ends,
makes a repeated or concurrent call reuse the same ImageBuild. One with the same
name and target is adopted; an existing target without such evidence is refused
rather than overwritten. A build is cancelled when its wait expires, and then
built anew by the next call. Before an image is approved its bases are checked
again (willmat ``check_build_bases``).

A **private target project** (anonymous Harbor reads answer 401/403) is
supported with ``image_build.digest_from_build_log``, following wisehub's
convention on this deployment: whether the target exists is decided by
ImageBuild records and receipts instead of Harbor, the build log may show the
outcome before Lavas does, the pushed digest is parsed strictly from the log,
and the digest the tag finally names is confirmed by a resolve probe.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any, NoReturn

from molq.errors import MolqError
from molq.image import PreparedImage
from molq.lavas.build_api import ENDED, ImageBuilds, log_outcome, pushed_digest
from molq.lavas.failures import UNAVAILABLE, refused, why
from molq.lavas.harbor import parse
from molq.lavas.image_context import snapshot
from molq.lavas.image_plan import BuildPlan, Planner
from molq.lavas.image_receipt import Receipt
from molq.lavas.waiting import Limit, locked

Record = dict[str, Any]  # receipt.json

_DETAILS = (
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


class Build:
    """The image of one plan."""

    def __init__(self, planner: Planner, builds: ImageBuilds, plan: BuildPlan) -> None:
        self.planner = planner
        self.builds = builds
        self.plan = plan
        self.settings = planner.build
        self.receipt = Receipt(Path(plan.receipt_dir))

    def run(self) -> PreparedImage:
        """Build the image, or return the one that a build already made."""
        self.receipt.directory.mkdir(parents=True, exist_ok=True)
        seconds = self.settings.timeout_seconds
        with locked(self.receipt.lock, "builds this image", seconds):
            self.receipt.save("plan.json", self.plan.public())
            self.builds.lavas.check_owner()
            record = self._resume() or self._start()
            if record.get("state") == "SUCCEEDED" and record.get("image"):
                self._unmoved(record["image"], "built")
                return self._prepared(record)
            return self._approve(self._wait(record))

    def from_lock(self, lock: Mapping[str, Any]) -> PreparedImage | None:
        """The image of an earlier build, if it still is what the target names."""
        if not self._is_mine(lock):
            raise refused(
                "ImageRequest.lock was prepared from another context or target",
                target=self.plan.target,
                locked=lock.get("target"),
            )
        image = lock.get("image")
        if not isinstance(image, str) or "@sha256:" not in image:
            return None
        details = {**lock, "reused_lock": True}
        if not self._unmoved(image, "locked"):
            # Private target: the build receipt is the only evidence.
            if (self.receipt.read() or {}).get("image") != image:
                return None
            details["target_check"] = "receipt"
        return PreparedImage(self._named(image), details)

    def _is_mine(self, record: Mapping[str, Any]) -> bool:
        return (
            record.get("target") == self.plan.target
            and record.get("context_sha256") == self.plan.context_sha256
        )

    def _unmoved(self, image: str, what: str) -> bool:
        """Whether Harbor confirms that the target tag still names ``image``.

        ``False`` means that it does not show the target; a moved tag raises.
        """
        readable, current = self.planner.tag_digest(self.plan.target)
        if readable and current != image.rsplit("@", 1)[1]:
            raise MolqError(
                "IMAGE_TARGET_CHANGED",
                f"Harbor no longer maps the {what} target tag to the {what} digest",
                target=self.plan.target,
                actual=current,
                expected=image,
            )
        return readable

    def _named(self, image: str) -> str:
        """``repo:tag@digest``: Lavas pulls by tag, and molq checks the digest."""
        return self.plan.target + "@" + image.rsplit("@", 1)[1]

    def _prepared(self, record: Record) -> PreparedImage:
        details = {key: record[key] for key in _DETAILS if key in record}
        details["build_id"] = record.get("id")
        details["receipt"] = str(self.receipt.path)
        return PreparedImage(self._named(record["image"]), details)

    @contextmanager
    def _of(self, record: Record) -> Iterator[None]:
        """Errors name the build that exists by now."""
        try:
            yield
        except MolqError as error:
            where = {"build_id": record["id"], "receipt": str(self.receipt.path)}
            error.context = {**error.context, **where}
            if error.outcome == "not_applied":
                error.outcome = "applied"
            raise

    # -- finding it again --------------------------------------------------------------

    def _matching(self) -> list[Record]:
        given_up = self.receipt.given_up()
        found = self.builds.matching(self.plan.name, self.plan.target)
        return [row for row in found if row["id"] not in given_up]

    def _resume(self) -> Record | None:
        """The build that the receipt remembers, or ``None`` to start one."""
        record = self.receipt.read()
        if record is None:
            return None
        if not record.get("id") and record.get("state") == "rejected_before_create":
            self.receipt.set_aside("rejected")
            return None
        if not self._is_mine(record):
            raise refused(
                "local build identity mismatch", receipt=str(self.receipt.path)
            )
        if not record.get("id"):
            return self._find_requested(record)
        if record.get("cancel_requested"):
            return self._after_cancel(record)
        return {**record, "reused_build": True}

    def _find_requested(self, record: Record) -> Record | None:
        """The build of a creation whose answer never came."""
        matching = self._matching()
        if len(matching) == 1:
            return self._adopt(record, matching[0])
        if not matching and record.get("refused"):
            self.receipt.set_aside("rejected")
            return None
        raise MolqError(
            "OUTCOME_UNKNOWN",
            "previous build creation outcome ambiguous: Lavas lists "
            f"{len(matching)} builds of this name; delete the receipt once you know "
            "that none of them runs",
            outcome="unknown",
            name=self.plan.name,
            matches=len(matching),
            receipt=str(self.receipt.path),
        )

    def _adopt(self, record: Record, build: Record) -> Record:
        record = {**record, "id": build["id"], "reused_build": True}
        self.receipt.write(record)
        return record

    def _after_cancel(self, record: Record) -> Record | None:
        """``None`` once the build that molq cancelled is over without an image."""
        listed = self.builds.matching(self.plan.name, self.plan.target)
        states = {row["id"]: row["state"] for row in listed}
        state = states.get(record["id"], "DELETED")
        if state not in {"SUCCEEDED", "DELETED"}:
            state = self.builds.settle(record["id"])
        if state is None:
            raise MolqError(
                UNAVAILABLE,
                "the build that molq cancelled has not ended yet; try again later",
                build_id=record["id"],
                receipt=str(self.receipt.path),
            )
        if state != "SUCCEEDED":
            self.receipt.set_aside("cancelled")
            return None
        kept = {k: v for k, v in record.items() if k != "cancel_requested"}
        self.receipt.write(kept)
        return {**kept, "reused_build": True}

    # -- its creation ------------------------------------------------------------------

    def _start(self) -> Record:
        """Adopt the build that Lavas already has, or create it."""
        plan = self.plan
        record: Record = {
            "target": plan.target,
            "tag": plan.tag,
            "context_sha256": plan.context_sha256,
            "family": plan.family,
            "name": plan.name,
            "build_key": plan.build_key,
            "base_images": plan.base_images,
            "rendered_dockerfile_sha256": plan.rendered_dockerfile_sha256,
        }
        matching = self._matching()
        if len(matching) > 1:
            raise refused("ambiguous existing image builds", name=plan.name)
        if matching:
            return self._adopt(record, matching[0])
        readable, existing = self.planner.tag_digest(plan.target)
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
        return self._create(record)

    def _create(self, record: Record) -> Record:
        plan, receipt = self.plan, self.receipt
        body = self.builds.request(
            name=plan.name,
            target=plan.target,
            dockerfile=plan.rendered_dockerfile,
            purpose="molq-image",
            comment="molq lavas image preparer: content-addressed build of "
            f"{plan.family} (context {plan.context_sha256[:16]})",
            **{"molq-image-family": plan.family},
        )
        (receipt.directory / "Dockerfile.lavas").write_text(plan.rendered_dockerfile)
        receipt.save("spec.json", body)
        requested = {**record, "state": "create_requested"}
        receipt.write(requested)
        try:
            created = self.builds.create(body)
        except MolqError as error:
            if error.outcome == "not_applied":
                rejected = {"state": "rejected_before_create", "error": error.kind}
                if error.kind == "IMAGE_BUILD_REJECTED" and not self._absent():
                    rejected = {"refused": error.kind}
                receipt.write({**requested, **rejected})
            error.context = {**error.context, "receipt": str(receipt.path)}
            raise
        record = {**record, "id": created["id"]}
        receipt.write(record)
        return record

    def _absent(self) -> bool:
        """Only a list without the build proves that a refusal made none."""
        try:
            return not self.builds.matching(self.plan.name, self.plan.target)
        except MolqError:
            return False

    # -- its end -----------------------------------------------------------------------

    def _wait(self, record: Record) -> Record:
        """Poll the build until it ends (willmat ``--wait``)."""
        limit = Limit(self.settings.timeout_seconds)
        while True:
            problem = None
            try:
                with self._of(record):
                    row = self.builds.get(record["id"])
            except MolqError as error:
                if error.kind != UNAVAILABLE:
                    raise
                problem = why(error)
            else:
                seen, problem = self._seen(row)
                record = {**record, **seen}
                self.receipt.write(record)
                if record["state"] in ENDED:
                    return record
            if limit.reached:
                self._give_up(record, problem)
            limit.pause(self.settings.poll_seconds)

    def _seen(self, row: Record) -> tuple[Record, str | None]:
        """What Lavas and the build log say of the build, and what went wrong."""
        seen = {
            "state": row["state"],
            "remote_state": "IMAGE_BUILD_STATE_" + row["state"],
            "namespace": row["namespace"],
        }
        if row["state"] in ENDED or not self.settings.digest_from_build_log:
            return seen, None
        try:
            text, _ = self.builds.logs(row)
        except MolqError as error:
            return seen, why(error)
        outcome = log_outcome(text, self.plan.target)
        if outcome is None:
            return seen, None
        # Lavas lags behind its build log (wisehub, observed live).
        return {**seen, "state": outcome, "state_source": "build log"}, None

    def _give_up(self, record: Record, problem: str | None) -> NoReturn:
        cancelled = False
        if not record.get("reused_build"):
            # Written first: a cancelled build must never pass for a failed one.
            self.receipt.write({**record, "cancel_requested": True})
            cancelled = self.builds.cancel(record["id"])
            if not cancelled:
                self.receipt.write(record)
        raise MolqError(
            "IMAGE_BUILD_TIMEOUT",
            "image build exceeded its bounded wait"
            + ("; cancellation requested" if cancelled else ""),
            outcome="applied",
            build_id=record["id"],
            state=record.get("state"),
            last_error=problem,
            receipt=str(self.receipt.path),
        )

    def _approve(self, record: Record) -> PreparedImage:
        text, logs, problem = "", None, None
        try:
            text, raw = self.builds.logs(record)
            logs = str(self.receipt.save("logs.json", raw))
        except MolqError as error:
            problem = why(error)
        with self._of(record):
            if record["state"] != "SUCCEEDED":
                raise MolqError(
                    "IMAGE_BUILD_FAILED",
                    f"Lavas image build ended {record['state']}",
                    state=record["state"],
                    logs=logs,
                    logs_error=problem,
                )
            self.planner.check_bases(record.get("base_images") or [])
            target = self.plan.target
            record = {**record, "pushed_digest": pushed_digest(text, target)}
            readable, digest = self.planner.tag_digest(target)
            if readable:
                record["digest_source"] = "Harbor artifact of the target tag"
            else:
                record, digest = self._private_digest(record, problem)
            if digest is None:
                raise MolqError(
                    "OUTCOME_UNKNOWN",
                    "image build succeeded but Harbor does not list its target",
                    outcome="unknown",
                    target=target,
                )
        image = parse(target).pinned(digest)
        catalog = {"image": image, "tags": [self.plan.tag]}  # an entry of willmat's
        record = {**record, "image": image, "catalog_entry": catalog}
        self.receipt.write(record)
        return self._prepared(record)

    def _private_digest(
        self, record: Record, problem: str | None
    ) -> tuple[Record, str]:
        """Digest of a target Harbor will not show: build log, then resolve probe."""
        target = self.plan.target
        if problem is not None:
            raise MolqError(
                UNAVAILABLE,
                "the build log, which names the pushed digest, could not be read",
                detail=problem,
            )
        if record["pushed_digest"] is None:
            self.receipt.write(record)
            raise MolqError(
                "IMAGE_DIGEST_UNVERIFIED",
                "the build log names no single pushed digest for the target",
                target=target,
            )
        probe = self.builds.resolve(target)
        source = (
            f"Lavas builder resolve of {target} (probe "
            f"{probe['build_id']}); Harbor read denied, not checked against Harbor; "
            f"pushed digest {record['pushed_digest']} from build {record['id']} log"
        )
        record = {**record, "resolve_probe": probe, "digest_source": source}
        return record, str(probe["digest"])
