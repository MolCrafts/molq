"""The ``lavas`` image preparer: content-addressed builds through Lavas ImageBuild.

Registered under molq's ``molq.image_preparers`` entry point group as
``lavas``. It follows willmat-pipeline ``images/build.py`` rule for rule:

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
- a receipt per build key, written under a file lock, makes a repeated or
  concurrent call reuse the same ImageBuild; an ImageBuild with the same name
  and target is adopted; an existing target without such evidence is refused
  rather than overwritten;
- the build is polled to a terminal state (cancelled when its wait expires),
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

Every approved image is recorded in the cluster's ``built_images`` registry
(:mod:`molq.lavas.built`), which the Scheduler uses to name the tag Lavas
pulls.

The preparer reads the molq cluster definition named by ``$LAVAS_CLUSTER_FILE``
(or given to the constructor): its ``external.config`` is the Lavas cluster
config, including ``harbor``, ``image_build`` and ``built_images``.
"""

from __future__ import annotations

import hashlib
import os
import re
import time
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from molq.errors import MolqError
from molq.image import ImagePlan, ImagePreparer, ImageRequest, PreparedImage
from molq.lavas import budget, built
from molq.lavas import request as wire
from molq.lavas.config import BuildSettings, LavasConfig
from molq.lavas.harbor import PIPELINE_PREFIX, Harbor, Refused, base_tag, parse
from molq.lavas.http import HTTPFailure, NotSent, Uncertain
from molq.lavas.image_build import ImageBuilds, log_outcome, pushed_digest
from molq.lavas.image_context import (
    base_changed,
    check_dockerfile,
    context_digest,
    detail,
    load_cluster,
    load_mirrors,
    locked,
    preferred_entry,
    read_json,
    refused,
    snapshot,
    unavailable,
    write_json,
)

CLUSTER_ENV = "LAVAS_CLUSTER_FILE"
PLATFORM = "linux/amd64"
PROFILE_KEYS = {"context", "family"}
_FAMILY = re.compile(r"[a-z0-9][a-z0-9-]{0,48}")
_DENIED = {401, 403}
_SOURCE_EVIDENCE = (
    "Original digest-pinned source retained; transport tag registry digests "
    "checked before/after; builder imageID not exposed"
)


# -- the preparer -------------------------------------------------------------------


class LavasImagePreparer(ImagePreparer):
    """Build digest-addressed images with Lavas ImageBuild.

    ``ImageRequest`` fields:

    - ``profile``: ``{"context": "<absolute directory with a Dockerfile>",
      "family": "<image family, [a-z0-9][a-z0-9-]{0,48}>"}``; nothing else.
    - ``platform``: must be ``linux/amd64``.
    - ``target``: optional; when given it must equal the cluster name.
    - ``lock``: optional ``details`` of an earlier :class:`PreparedImage`;
      when its target and context digest match and Harbor still maps the
      target tag to its digest, that image is returned without any build.

    Args:
        cluster_file: molq cluster definition; default ``$LAVAS_CLUSTER_FILE``.
        sleep: Waits between build polls (tests replace it).
        clock: Monotonic clock of the build deadline.
    """

    def __init__(
        self,
        cluster_file: str | None = None,
        *,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.cluster_file = cluster_file
        self.sleep = sleep
        self.clock = clock

    # -- configuration and request -------------------------------------------------

    def _setup(
        self, request: ImageRequest
    ) -> tuple[LavasConfig, BuildSettings, Harbor, Path, str]:
        path = self.cluster_file or os.environ.get(CLUSTER_ENV)
        if not path:
            raise MolqError(
                "IMAGE_PREPARER_UNAVAILABLE",
                f"Set {CLUSTER_ENV} to the Lavas cluster definition file",
            )
        name, config = load_cluster(path)
        if config.image_build is None:
            raise MolqError(
                "IMAGE_PREPARER_UNAVAILABLE",
                "The Lavas cluster config has no image_build section",
                path=path,
            )
        if request.target is not None and name is not None and request.target != name:
            raise refused(
                "ImageRequest.target names another cluster",
                target=request.target,
                cluster=name,
            )
        if request.platform != PLATFORM:
            raise refused(
                f"Lavas ImageBuild builds {PLATFORM} only", platform=request.platform
            )
        profile = dict(request.profile)
        unknown = sorted(set(profile) - PROFILE_KEYS)
        if unknown:
            raise refused(
                "unknown profile fields " + ", ".join(unknown), fields=unknown
            )
        family = profile.get("family")
        if not isinstance(family, str) or not _FAMILY.fullmatch(family):
            raise refused("unsafe family name", family=family)
        context = profile.get("context")
        if not isinstance(context, str) or not context.startswith("/"):
            raise refused("profile.context must be an absolute directory path")
        directory = Path(context).resolve()
        if not directory.is_dir():
            raise refused("build context is not a directory", context=context)
        return config, config.image_build, Harbor(config), directory, family

    # -- bases (willmat ``resolve_build_base`` / ``check_build_bases``) --------------

    def _harbor(self, call: Callable[[], Any], what: str) -> Any:
        try:
            return call()
        except (NotSent, Uncertain, HTTPFailure) as error:
            raise unavailable(f"Harbor {what} failed", detail=detail(error)) from None

    def _resolve_base(
        self, harbor: Harbor, mirrors: Mapping[str, dict[str, Any]], reference: str
    ) -> dict[str, Any]:
        selected = preferred_entry({"image": reference}, mirrors)
        try:
            pinned = harbor.canonical(selected["image"])
        except Refused as error:
            raise refused(
                "Lavas build bases must use the configured internal Harbor",
                base=reference,
                detail=str(error),
            ) from None
        expected = str(pinned.digest)
        tags = list(selected.get("tags", []))
        if not tags:
            found = self._harbor(lambda: harbor.artifact(pinned), "base lookup")
            if found is None:
                raise refused("pinned build base is not in Harbor", base=reference)
            if found["digest"] != expected:
                raise base_changed(
                    "registry digest differs from pinned build base", base=reference
                )
            tags = [str(t["name"]) for t in found.get("tags") or [] if t.get("name")]
        try:
            tag = base_tag(tags)
        except Refused as error:
            raise refused(str(error), base=reference) from None
        transport = pinned.tagged(tag)
        actual = self._harbor(lambda: harbor.digest(parse(transport)), "base check")
        if actual != expected:
            raise base_changed(
                "build base tag changed from its pinned digest",
                base=reference,
                transport=transport,
                actual=actual,
                expected=expected,
            )
        identity = {"requested": reference, "transport": transport, "digest": expected}
        if "mirrored_from" in selected:
            identity["mirrored_from"] = selected["mirrored_from"]
            identity["mirror_receipt"] = selected["mirror_receipt"]
        return identity

    def _render(
        self, harbor: Harbor, mirrors: Mapping[str, dict[str, Any]], source: str
    ) -> tuple[str, list[dict[str, Any]]]:
        """willmat ``render_backend_dockerfile``: pinned bases become tags."""
        identities: list[dict[str, Any]] = []

        def from_line(match: re.Match[str]) -> str:
            prefix, reference, suffix = match.groups()
            if "@sha256:" not in reference:
                return match.group(0)
            identity = self._resolve_base(harbor, mirrors, reference)
            identities.append(identity)
            return prefix + identity["transport"] + suffix

        rendered = re.sub(
            r"^(\s*FROM\s+)(\S+)([^\n]*)$", from_line, source, flags=re.M | re.I
        )

        def copy_from(match: re.Match[str]) -> str:
            reference = match.group(1)
            if "@sha256:" not in reference:
                return match.group(0)
            identity = self._resolve_base(harbor, mirrors, reference)
            identities.append(identity)
            return "--from=" + identity["transport"]

        rendered = re.sub(r"--from=([^\s]+)", copy_from, rendered)
        return rendered, identities

    def _check_bases(self, harbor: Harbor, identities: list[dict[str, Any]]) -> None:
        for identity in identities:
            transport = identity["transport"]
            actual = self._harbor(lambda: harbor.digest(parse(transport)), "base check")
            if actual != identity["digest"]:
                raise base_changed(
                    "build base tag changed during build; image cannot be approved",
                    transport=transport,
                    actual=actual,
                    expected=identity["digest"],
                )

    # -- plan ---------------------------------------------------------------------

    def _plan(self, request: ImageRequest) -> dict[str, Any]:
        config, build, harbor, context, family = self._setup(request)
        files = snapshot(context)
        source_bytes = (context / "Dockerfile").read_bytes()
        if hashlib.sha256(source_bytes).hexdigest() != files["Dockerfile"]:
            raise refused("build context changed during preparation")
        source = source_bytes.decode("utf-8")
        check_dockerfile(source)
        digest = context_digest(files)
        tag = PIPELINE_PREFIX + digest[:16]
        target = f"{harbor.settings.host}/{build.repository_prefix}-{family}:{tag}"
        build_key = hashlib.sha256(target.encode()).hexdigest()
        mirrors = load_mirrors(build.mirrors, harbor)
        rendered, bases = self._render(harbor, mirrors, source)
        return {
            "context": str(context),
            "files": files,
            "context_sha256": digest,
            "family": family,
            "target": target,
            "tag": tag,
            "build_key": build_key,
            "name": "wm-image-" + family[:24] + "-" + build_key[:16],
            "base_images": bases,
            "rendered_dockerfile": rendered,
            "rendered_dockerfile_sha256": hashlib.sha256(rendered.encode()).hexdigest(),
            "resources": {
                "cpu": build.cpu,
                "memory_gib": build.memory_gib,
                "resource_groups": list(build.resource_groups),
            },
            "receipt_dir": str(Path(build.receipts) / family / build_key),
            "_config": config,
            "_harbor": harbor,
        }

    def plan(self, request: ImageRequest) -> ImagePlan:
        """Resolve the target and every base without building or writing."""
        plan = self._plan(request)
        readable, existing = self._target(plan)
        receipt = Path(plan["receipt_dir"]) / "receipt.json"
        details = _public(plan)
        details["target_readable"] = readable
        details["target_digest"] = existing
        details["receipt"] = read_json(receipt)
        return ImagePlan(details=details)

    def _target(self, plan: dict[str, Any]) -> tuple[bool, str | None]:
        """``(readable, digest)`` of the target tag in Harbor.

        A 401/403 answer means a private project: with
        ``digest_from_build_log`` it is ``(False, None)``, otherwise an error.
        """
        harbor: Harbor = plan["_harbor"]
        build: BuildSettings = plan["_config"].image_build
        try:
            return True, harbor.digest(parse(plan["target"]))
        except HTTPFailure as error:
            if error.status in _DENIED and build.digest_from_build_log:
                return False, None
            raise unavailable(
                "Harbor target lookup failed", detail=detail(error)
            ) from None
        except (NotSent, Uncertain) as error:
            raise unavailable(
                "Harbor target lookup failed", detail=detail(error)
            ) from None

    # -- resolve -------------------------------------------------------------------

    def resolve(self, reference: str, target: str | None = None) -> PreparedImage:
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
        path = self.cluster_file or os.environ.get(CLUSTER_ENV)
        if not path:
            raise MolqError(
                "IMAGE_PREPARER_UNAVAILABLE",
                f"Set {CLUSTER_ENV} to the Lavas cluster definition file",
            )
        name, config = load_cluster(path)
        if config.image_build is None:
            raise MolqError(
                "IMAGE_PREPARER_UNAVAILABLE",
                "The Lavas cluster config has no image_build section",
                path=path,
            )
        if target is not None and name is not None and target != name:
            raise refused(
                "resolve target names another cluster", target=target, cluster=name
            )
        harbor = Harbor(config)
        try:
            parsed = harbor.canonical(reference)
        except Refused as error:
            raise refused(str(error), reference=reference) from None
        if parsed.digest is not None:
            return PreparedImage(
                reference=parsed.pinned(parsed.digest),
                details={"source": "already pinned", "reference": reference},
            )
        tagged = parsed.tagged(str(parsed.tag))
        try:
            digest = harbor.digest(parsed)
        except HTTPFailure as error:
            if (
                error.status not in _DENIED
                or not config.image_build.digest_from_build_log
            ):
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
                reference=parsed.pinned(digest),
                details={"source": "harbor", "reference": tagged, "digest": digest},
            )
        lavas = ImageBuilds(config)
        lavas.require_owner()
        build = config.image_build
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
            )
        return PreparedImage(
            reference=parsed.pinned(str(probe["digest"])),
            details={
                "source": "lavas resolve probe (Harbor read denied)",
                "reference": tagged,
                "digest": probe["digest"],
                "probe": probe,
            },
        )

    # -- prepare -------------------------------------------------------------------

    def prepare(self, request: ImageRequest) -> PreparedImage:
        """Build (or reuse) the image and return its Harbor digest reference."""
        plan = self._plan(request)
        config: LavasConfig = plan["_config"]
        harbor: Harbor = plan["_harbor"]
        if request.lock:
            reused = self._from_lock(harbor, plan, request.lock)
            if reused is not None:
                return reused
        lavas = ImageBuilds(config)
        out = Path(plan["receipt_dir"])
        out.mkdir(parents=True, exist_ok=True)
        write_json(out / "plan.json", _public(plan))
        receipt = out / "receipt.json"
        with locked(out.with_suffix(".lock")):
            record = self._reconcile(lavas, harbor, plan, receipt, config)
        if record.get("state") == "SUCCEEDED" and record.get("image"):
            readable, current = self._target(plan)
            if readable and current != record["image"].rsplit("@", 1)[1]:
                raise MolqError(
                    "IMAGE_TARGET_CHANGED",
                    "Harbor no longer maps the built target tag to the built digest",
                    target=plan["target"],
                    actual=current,
                    expected=record["image"],
                )
            self._register(config, record, receipt)
            return _prepared(record, receipt)
        record = self._wait(lavas, plan, record, receipt, config)
        return self._approve(lavas, harbor, plan, record, receipt, out)

    def _from_lock(
        self, harbor: Harbor, plan: dict[str, Any], lock: Mapping[str, Any]
    ) -> PreparedImage | None:
        if (
            lock.get("target") != plan["target"]
            or lock.get("context_sha256") != plan["context_sha256"]
        ):
            raise refused(
                "ImageRequest.lock was prepared from another context or target",
                target=plan["target"],
                locked=lock.get("target"),
            )
        image = lock.get("image")
        if not isinstance(image, str) or "@sha256:" not in image:
            return None
        readable, current = self._target(plan)
        if not readable:
            # Private target: the build receipt is the only evidence.
            receipt = read_json(Path(plan["receipt_dir"]) / "receipt.json") or {}
            if receipt.get("image") != image:
                return None
            details = {**dict(lock), "reused_lock": True, "target_check": "receipt"}
            return PreparedImage(reference=image, details=details)
        if current != image.rsplit("@", 1)[1]:
            raise MolqError(
                "IMAGE_TARGET_CHANGED",
                "Harbor no longer maps the locked target tag to the locked digest",
                target=plan["target"],
                actual=current,
                expected=image,
            )
        return PreparedImage(
            reference=image, details={**dict(lock), "reused_lock": True}
        )

    def _reconcile(
        self,
        lavas: ImageBuilds,
        harbor: Harbor,
        plan: dict[str, Any],
        receipt: Path,
        config: LavasConfig,
    ) -> dict[str, Any]:
        """Find or create the one ImageBuild of this build key (under the lock)."""
        lavas.require_owner()
        record = read_json(receipt)
        if (
            record
            and not record.get("id")
            and record.get("state") == ("rejected_before_create")
        ):
            receipt.replace(receipt.with_suffix(f".rejected-{time.time_ns()}.json"))
            record = None
        if record:
            if (
                record.get("target") != plan["target"]
                or record.get("context_sha256") != plan["context_sha256"]
            ):
                raise refused("local build identity mismatch", receipt=str(receipt))
            if not record.get("id"):
                matching = lavas.matching(plan["name"], plan["target"])
                if len(matching) != 1:
                    raise MolqError(
                        "OUTCOME_UNKNOWN",
                        "previous build creation outcome ambiguous; reconcile the "
                        "exact build name before retry",
                        outcome="unknown",
                        name=plan["name"],
                        matches=len(matching),
                    )
                record["id"] = matching[0]["id"]
                write_json(receipt, record)
            record["reused_build"] = True
            return record
        record = {
            "target": plan["target"],
            "tag": plan["tag"],
            "context_sha256": plan["context_sha256"],
            "family": plan["family"],
            "name": plan["name"],
            "build_key": plan["build_key"],
            "base_images": plan["base_images"],
            "rendered_dockerfile_sha256": plan["rendered_dockerfile_sha256"],
            "source_identity_evidence": _SOURCE_EVIDENCE,
        }
        matching = lavas.matching(plan["name"], plan["target"])
        if len(matching) > 1:
            raise refused("ambiguous existing image builds", name=plan["name"])
        if matching:
            record.update(id=matching[0]["id"], reused_build=True)
            write_json(receipt, record)
            return record
        readable, existing = self._target(plan)
        if not readable:
            record["target_check"] = (
                "Harbor read denied (private project); ImageBuild records and "
                "receipts decide whether the target exists"
            )
        if existing is not None:
            raise refused(
                "immutable target already exists; inspect/reuse its digest instead "
                "of overwriting",
                target=plan["target"],
                digest=existing,
            )
        if snapshot(Path(plan["context"])) != plan["files"]:
            raise refused("build context changed after preparation")
        out = receipt.parent
        (out / "Dockerfile.lavas").write_text(plan["rendered_dockerfile"])
        build = config.image_build
        assert build is not None
        body = wire.create_image_build(
            name=plan["name"],
            target=plan["target"],
            dockerfile=plan["rendered_dockerfile"],
            cpu=build.cpu,
            memory_gib=build.memory_gib,
            resource_groups=list(build.resource_groups),
            labels={
                "owner": config.owner,
                "managed-by": "molq",
                "purpose": "molq-image",
                "molq-image-family": plan["family"],
            },
            comment="molq lavas image preparer: content-addressed build of "
            f"{plan['family']} (context {plan['context_sha256'][:16]})",
        )
        write_json(out / "spec.json", body)
        write_json(receipt, {**record, "state": "create_requested"})
        ledger = config.cpu_budget
        owner = "image:" + plan["build_key"]
        if ledger:
            record["cpu_reservation"] = budget.acquire(
                ledger, build.cpu, owner, kind=budget.IMAGE
            )
            write_json(receipt, {**record, "state": "create_requested"})
        try:
            created = lavas.create(body)
        except MolqError as error:
            if error.outcome == "not_applied" and not lavas.matching(
                plan["name"], plan["target"], quiet=True
            ):
                if ledger:
                    budget.release(
                        ledger,
                        owner,
                        "backend rejected; exact remote name and target absent",
                        kind=budget.IMAGE,
                    )
                write_json(
                    receipt,
                    {**record, "state": "rejected_before_create", "error": error.kind},
                )
            raise
        if ledger:
            budget.bind(ledger, owner, created["id"], kind=budget.IMAGE)
        record["id"] = created["id"]
        write_json(receipt, record)
        return record

    def _wait(
        self,
        lavas: ImageBuilds,
        plan: dict[str, Any],
        record: dict[str, Any],
        receipt: Path,
        config: LavasConfig,
    ) -> dict[str, Any]:
        """Poll the build to a terminal state (willmat ``--wait``)."""
        build = config.image_build
        assert build is not None
        deadline = self.clock() + build.timeout_seconds
        while True:
            row = lavas.get(record["id"])
            if (
                row is not None
                and build.digest_from_build_log
                and row["state"] not in wire.BUILD_TERMINAL
            ):
                text = lavas.logs(row["id"], row["namespace"])
                outcome = log_outcome(text[0], plan["target"]) if text else None
                if outcome is not None:
                    # Lavas lags behind its build log (wisehub, observed live).
                    record.update(
                        state=outcome,
                        remote_state="IMAGE_BUILD_STATE_" + row["state"],
                        namespace=row["namespace"],
                        state_source="build log",
                    )
                    write_json(receipt, record)
                    return record
            if row is not None:
                record["state"] = row["state"]
                record["remote_state"] = "IMAGE_BUILD_STATE_" + row["state"]
                record["namespace"] = row["namespace"]
                if row["state"] in wire.BUILD_TERMINAL:
                    if config.cpu_budget:
                        budget.release(
                            config.cpu_budget,
                            "image:" + plan["build_key"],
                            "image build confirmed " + row["state"],
                            kind=budget.IMAGE,
                        )
                    write_json(receipt, record)
                    return record
                write_json(receipt, record)
            if self.clock() >= deadline:
                cancelled = False
                if not record.get("reused_build"):
                    cancelled = lavas.cancel(record["id"])
                raise MolqError(
                    "IMAGE_BUILD_TIMEOUT",
                    "image build exceeded its bounded wait"
                    + ("; cancellation requested" if cancelled else ""),
                    outcome="applied",
                    build_id=record["id"],
                    state=record.get("state"),
                    receipt=str(receipt),
                )
            self.sleep(min(build.poll_seconds, max(0.0, deadline - self.clock())))

    def _approve(
        self,
        lavas: ImageBuilds,
        harbor: Harbor,
        plan: dict[str, Any],
        record: dict[str, Any],
        receipt: Path,
        out: Path,
    ) -> PreparedImage:
        logs = lavas.logs(record["id"], record.get("namespace") or "")
        text = logs[0] if logs is not None else ""
        if logs is not None:
            write_json(out / "logs.json", logs[1])
        if record["state"] != "SUCCEEDED":
            write_json(receipt, record)
            raise MolqError(
                "IMAGE_BUILD_FAILED",
                f"Lavas image build ended {record['state']}",
                outcome="applied",
                build_id=record["id"],
                state=record["state"],
                receipt=str(receipt),
                logs=str(out / "logs.json") if logs is not None else None,
            )
        self._check_bases(harbor, record.get("base_images") or [])
        target = parse(plan["target"])
        record["pushed_digest"] = pushed_digest(text, plan["target"])
        readable, digest = self._target(plan)
        if readable:
            record["digest_source"] = "Harbor artifact of the target tag"
        else:
            digest = self._private_digest(lavas, plan, record, receipt)
        if digest is None:
            raise MolqError(
                "OUTCOME_UNKNOWN",
                "image build succeeded but Harbor does not list its target",
                outcome="unknown",
                build_id=record["id"],
                target=plan["target"],
            )
        record["image"] = target.pinned(digest)
        record["catalog_entry"] = {"image": record["image"], "tags": [plan["tag"]]}
        write_json(receipt, record)
        self._register(plan["_config"], record, receipt)
        return _prepared(record, receipt)

    def _private_digest(
        self,
        lavas: ImageBuilds,
        plan: dict[str, Any],
        record: dict[str, Any],
        receipt: Path,
    ) -> str:
        """Digest of a target Harbor will not show: build log, then resolve probe."""
        if record["pushed_digest"] is None:
            write_json(receipt, record)
            raise MolqError(
                "IMAGE_DIGEST_UNVERIFIED",
                "the build log names no single pushed digest for the target",
                outcome="applied",
                build_id=record["id"],
                target=plan["target"],
                receipt=str(receipt),
            )
        build: BuildSettings = plan["_config"].image_build
        probe = lavas.resolve(
            plan["target"],
            timeout=build.resolve_timeout_seconds,
            poll=build.poll_seconds,
            sleep=self.sleep,
            clock=self.clock,
        )
        record["resolve_probe"] = probe
        if probe["digest"] is None:
            write_json(receipt, record)
            raise MolqError(
                "IMAGE_DIGEST_UNVERIFIED",
                "the resolve probe did not name one digest for the target tag",
                outcome="applied",
                build_id=record["id"],
                probe_build_id=probe["build_id"],
                receipt=str(receipt),
            )
        record["digest_source"] = (
            f"Lavas builder resolve of {plan['target']} (probe "
            f"{probe['build_id']}); Harbor read denied, not checked against Harbor; "
            f"pushed digest {record['pushed_digest']} from build {record['id']} log"
        )
        return str(probe["digest"])

    @staticmethod
    def _register(config: LavasConfig, record: dict[str, Any], receipt: Path) -> None:
        """Add the approved image to the cluster's ``built_images`` registry."""
        if not config.built_images:
            return
        try:
            built.record(
                config.built_images,
                record["image"],
                {
                    "tag": record["target"],
                    "build_id": record.get("id"),
                    "receipt": str(receipt),
                    "context_sha256": record.get("context_sha256"),
                    "digest_source": record.get("digest_source"),
                    "pushed_digest": record.get("pushed_digest"),
                },
            )
        except built.Invalid as error:
            raise MolqError(
                "IMAGE_TARGET_CHANGED", str(error), image=record["image"]
            ) from None


# -- results -----------------------------------------------------------------------


def _public(plan: dict[str, Any]) -> dict[str, Any]:
    return {
        k: v
        for k, v in plan.items()
        if not k.startswith("_") and k != "rendered_dockerfile"
    }


def _prepared(record: dict[str, Any], receipt: Path) -> PreparedImage:
    details = {
        key: record[key]
        for key in (
            "image",
            "target",
            "tag",
            "build_id",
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
            "target_check",
        )
        if key in record
    }
    details["build_id"] = record.get("id")
    details["receipt"] = str(receipt)
    return PreparedImage(reference=record["image"], details=details)
