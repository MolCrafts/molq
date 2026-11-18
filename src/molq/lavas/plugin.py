"""Lavas Scheduler: molq Job schema <-> Lavas jobs.

Platform state is the only job truth; this process keeps no job records.
"""

from __future__ import annotations

import json
import os
import re
from collections.abc import Mapping
from datetime import datetime
from typing import Any

from molq.errors import MolqError
from molq.lavas import request as wire
from molq.lavas.config import LavasConfig
from molq.lavas.http import (
    HTTPFailure,
    LavasHTTP,
    MissingCredential,
    NotSent,
    ReturnFailure,
    Uncertain,
)
from molq.scheduler_plugin import (
    JobSpecWire,
    JobWire,
    OutcomeUnknown,
    SchedulerPlugin,
    unsupported,
)

_RUN_DIR = re.compile(r"^(/.+)/\.molq/jobs/([0-9a-f]{32})$")
_TERMINAL = {"succeeded", "failed", "cancelled", "timed_out"}
_ACTIVE = {"queued", "running", "unknown"}
# HTTP statuses that prove a request was refused before it took effect.
# Others (408, 409, 425, 429, 5xx, ...) leave a mutation's outcome unknown.
_REFUSED = {400, 401, 403, 422}


def _unavailable(message: str, **context: Any) -> MolqError:
    return MolqError("SCHEDULER_UNAVAILABLE", message, **context)


class LavasPlugin(SchedulerPlugin):
    """External Scheduler for the Lavas platform."""

    name = "lavas"

    def __init__(self, config: Mapping[str, Any]) -> None:
        super().__init__(config)
        self.settings = LavasConfig.parse(config)
        self.http = LavasHTTP(self.settings)

    # -- validation ---------------------------------------------------------

    def validate(self, spec: JobSpecWire) -> None:
        execution: dict[str, Any] = dict(spec["execution"])
        if not execution.get("container"):
            raise unsupported(
                "Lavas jobs require execution.container with a digest image"
            )
        resources: dict[str, Any] = dict(spec.get("resources") or {})
        if resources.get("accelerators"):
            raise unsupported(
                "GPU and other accelerators are not supported on Lavas in v1"
            )
        if int(resources.get("nodes", 1)) != 1:
            raise unsupported("Lavas jobs run in one container; nodes must be 1")
        if "time_limit_seconds" in resources:
            raise unsupported("Lavas jobs have no time-limit field")
        wire.check_mounts(self.settings, dict(spec))
        scheduling: dict[str, Any] = dict(spec.get("scheduling") or {})
        extra = sorted(set(scheduling) - {"name"})
        if extra:
            raise unsupported(
                "Lavas cannot represent scheduling fields: " + ", ".join(extra)
            )

    def _location(self, directory: str) -> tuple[str, str]:
        match = _RUN_DIR.match(directory)
        if not match:
            raise MolqError(
                "INVALID_INPUT",
                "Job directory must be <project_root>/.molq/jobs/<run_id>",
                directory=directory,
            )
        if not self.settings.storage.contains(directory):
            raise MolqError(
                "INVALID_INPUT",
                "Job directory is not under the cluster's shared storage",
                directory=directory,
                shared_roots=list(self.settings.storage.shared_roots),
            )
        return match.group(1), match.group(2)

    def _body(
        self,
        spec: JobSpecWire,
        directory: str,
        allocation_script: str,
        request_key: str | None,
    ) -> dict[str, Any]:
        self.validate(spec)
        self._location(directory)
        return wire.create_job(
            self.settings, dict(spec), directory, allocation_script, request_key
        )

    # -- mutations ------------------------------------------------------------
    #
    # Outcome rules, shared by submit and cancel:
    # - nothing sent (connect/TLS/pin failure, missing key) -> not applied;
    # - HTTP 400/401/403/422, or RetCode that proves refusal (auth,
    #   INVALID_PARAMS) -> the platform rejected it, not applied;
    # - sent but no trustworthy answer, any other HTTP status, other RetCode
    #   -> unknown.

    def render(self, spec: JobSpecWire, directory: str, allocation_script: str) -> str:
        """The exact CreateJob JSON that submit would send (without credentials)."""
        body = self._body(spec, directory, allocation_script, None)
        return json.dumps(body, indent=2) + "\n"

    def _mutate(self, action: str, body: dict[str, Any], rejected_kind: str) -> Any:
        try:
            return self.http.post(body)
        except MissingCredential as error:
            raise _unavailable(
                "Lavas API key variable is not set", variable=str(error)
            ) from None
        except NotSent as error:
            raise _unavailable("Lavas API unreachable", detail=str(error)) from None
        except Uncertain as error:
            raise OutcomeUnknown(
                f"Lavas {action} outcome unknown", detail=str(error)
            ) from None
        except ReturnFailure as error:
            context: dict[str, Any] = {"ret_code": error.code, "msg": error.message}
            if error.request_id:
                context["req_uuid"] = error.request_id
            if error.rejected():
                raise MolqError(
                    rejected_kind, f"Lavas rejected {action}", **context
                ) from None
            raise OutcomeUnknown(
                f"Lavas {action} failed after dispatch", **context
            ) from None
        except HTTPFailure as error:
            if error.status in _REFUSED:
                raise MolqError(
                    rejected_kind,
                    f"Lavas rejected {action}",
                    status=error.status,
                    body=error.body,
                ) from None
            raise OutcomeUnknown(
                f"Lavas {action} failed after dispatch", status=error.status
            ) from None

    def _check_job_env(self, spec: JobSpecWire, allocation_script: str) -> None:
        """Never let the Lavas API key reach a job (env or script text)."""
        name = self.settings.api_key_env
        key = os.environ.get(name, "")
        execution: dict[str, Any] = dict(spec["execution"])
        environments = [
            dict((execution.get("container") or {}).get("env") or {}),
            dict(execution.get("env") or {}),
            *(dict(unit.get("env") or {}) for unit in execution["units"]),
        ]
        for environment in environments:
            if name in environment or (key and key in environment.values()):
                raise MolqError(
                    "INVALID_INPUT",
                    "Job environment must not carry the Lavas API key",
                    variable=name,
                )
        if key and key in allocation_script:
            raise MolqError(
                "INVALID_INPUT", "Job script must not carry the Lavas API key"
            )

    def submit(
        self,
        spec: JobSpecWire,
        directory: str,
        allocation_script: str,
        request_key: str | None,
    ) -> JobWire:
        body = self._body(spec, directory, allocation_script, request_key)
        project_root, _ = self._location(directory)
        storage = self.settings.storage
        if storage.isolate in ("job_dir", "project") and not storage.mount_paths:
            raise unsupported(
                f"Refusing to submit: storage.isolate={storage.isolate} needs storage.mount_paths "
                "to list every mount path the storage types provide (fail closed)"
            )
        self._check_job_env(spec, allocation_script)
        result = self._mutate("CreateJob", body, "SUBMISSION_REJECTED")
        if not isinstance(result, dict) or not result.get("Id"):
            raise OutcomeUnknown("Lavas CreateJob returned no job ID")
        return wire.normalize(result, project_root)

    def cancel(self, job: JobWire) -> dict[str, str]:
        if job["state"] in _TERMINAL:
            return {"outcome": "already_terminal"}
        self._mutate("CancelJob", wire.cancel_job(job["native_id"]), "CANCEL_REJECTED")
        return {"outcome": "accepted"}

    # -- observation ----------------------------------------------------------

    def _list(self, **filters: Any) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        for page in range(1, 11):
            params = wire.list_jobs(page=page, page_size=100, **filters)
            try:
                result = self.http.get(params)
            except MissingCredential as error:
                raise _unavailable(
                    "Lavas API key variable is not set", variable=str(error)
                ) from None
            except (NotSent, Uncertain) as error:
                raise _unavailable("Lavas API unavailable", detail=str(error)) from None
            except ReturnFailure as error:
                raise _unavailable(
                    "Lavas ListJobs failed", ret_code=error.code, msg=error.message
                ) from None
            except HTTPFailure as error:
                raise _unavailable(
                    "Lavas API error", status=error.status, body=error.body
                ) from None
            batch, total = wire.job_items(result)
            items.extend(batch)
            if len(batch) < 100 or (total is not None and len(items) >= total):
                return items
        raise MolqError("PARTIAL_FAILURE", "More than 1000 matching Lavas jobs")

    def query_many(
        self, ids: list[str], project_root: str | None
    ) -> dict[str, JobWire]:
        wanted = set(ids)
        jobs: dict[str, JobWire] = {}
        for start in range(0, len(ids), 100):
            for item in self._list(ids=ids[start : start + 100]):
                job = wire.normalize(item, project_root)
                if job["native_id"] in wanted:
                    jobs[job["native_id"]] = job
        return jobs

    def list_jobs(self, project_root: str | None) -> list[JobWire]:
        label = f"{wire.MANAGED_LABEL}=molq"
        jobs = [wire.normalize(item, project_root) for item in self._list(label=label)]
        return [job for job in jobs if job["state"] in _ACTIVE]

    def recover_submission(
        self,
        directory: str,
        since: datetime,
        native_id: str | None,
        name: str | None,
        indices: list[int] | None,
        request_key: str | None,
    ) -> JobWire:
        project_root, run_id = self._location(directory)
        expected = wire.job_name(run_id)
        if native_id:
            found = self.query_many([native_id], project_root).get(native_id)
            if found is not None and found.get("name") == expected:
                return found
            raise OutcomeUnknown(
                "Lavas job evidence does not match", native_id=native_id
            )
        label = f"{wire.RUN_ID_LABEL}={run_id}"
        if request_key:
            label = f"{wire.REQUEST_KEY_LABEL}={wire.label_value(request_key)}"
        matches = [
            item
            for item in self._list(name=expected, label=label)
            if item.get("Name") == expected
            and (item.get("Labels") or {}).get(wire.RUN_ID_LABEL) == run_id
            and item.get("State") != "JOB_STATE_DELETED"
        ]
        if len(matches) != 1:
            raise OutcomeUnknown(
                "Lavas submission evidence is absent or ambiguous",
                matches=len(matches),
            )
        return wire.normalize(matches[0], project_root)

    # -- diagnostics ------------------------------------------------------------

    def check(self) -> dict[str, Any]:
        """Read-only key check: ``{"username", "valid"}`` only, never the key."""
        try:
            answer = self.http.verify_key()
        except MissingCredential as error:
            raise _unavailable(
                "Lavas API key variable is not set", variable=str(error)
            ) from None
        except (NotSent, Uncertain) as error:
            raise _unavailable("Lavas API unavailable", detail=str(error)) from None
        except HTTPFailure as error:
            raise _unavailable("Lavas API error", status=error.status) from None
        return {
            "username": answer.get("username"),
            "valid": answer.get("valid") is True,
        }
