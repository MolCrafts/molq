"""The Lavas API (shapes confirmed from the lavas 0.12.0 SDK).

- ``/dynamic`` actions answer ``{"RetCode", "Msg", "ReqUuid", "Result"}``;
  ``RetCode != 0`` is an error and the payload is ``Result``.
- The key travels in ``X-API-Key``.
- Lists come in pages (:meth:`Lavas.every`).
"""

from __future__ import annotations

import json
import os
from collections.abc import Callable
from typing import Any
from urllib.parse import urlencode

from molq.errors import MolqError
from molq.lavas.config import LavasConfig
from molq.lavas.failures import Verdict
from molq.lavas.http import Service

PAGE = 100  # items asked for at once
MAX_PAGES = 100
_HTTP: dict[int, Verdict] = {
    400: "refused",
    401: "denied",
    403: "denied",
    422: "refused",
}


class Lavas:
    """Lavas as the configured account; each failure is a ``RequestFailure``.

    Args:
        config: Lavas settings.
        unavailable: The kind of an error that may go away by itself.
    """

    def __init__(self, config: LavasConfig, unavailable: str) -> None:
        self.config = config
        self.service = Service(
            "Lavas", config.api, config.pin_sha256, config, unavailable
        )

    def get(self, parameters: dict[str, Any]) -> Any:
        """``GET /dynamic?Action=...``; returns the envelope's ``Result``."""
        path = "/dynamic?" + urlencode(parameters)
        return self._result(parameters["Action"], "GET", path, None)

    def post(self, body: dict[str, Any]) -> Any:
        """``POST /dynamic``, sending ``body`` as it stands."""
        payload = json.dumps(body).encode()
        return self._result(body["Action"], "POST", "/dynamic", payload)

    def every(self, key: str, ask: Callable[[int], Any]) -> list[dict[str, Any]]:
        """The items of all pages of the list ``key``; ``ask`` gets one page.

        A part is never returned, because callers conclude from it that something
        does not exist: then it raises.
        """
        items: dict[str, dict[str, Any]] = {}
        for page in range(1, MAX_PAGES + 1):
            result = ask(page)
            # An empty list is left out, but not one that has another name.
            if not isinstance(result, dict) or (
                key not in result and any(map(_has_items, result.values()))
            ):
                raise self.service.failure(key, f"the answer has no {key}")
            total = result.get("Total", result.get("TotalSize"))
            batch = result.get(key) or []
            if not all(isinstance(item, dict) and item.get("Id") for item in batch):
                raise self.service.failure(key, f"an item of {key} has no Id")
            before = len(items)
            items |= {str(item["Id"]): item for item in batch}
            known, grew = isinstance(total, int), len(items) > before
            if not (known and len(items) < total) and (
                len(batch) < PAGE or (known and not grew)
            ):
                return list(items.values())
            if not grew:
                break
        raise self.service.failure(key, f"only {len(items)} of them were listed")

    def check_owner(self) -> None:
        """``POST /api_keys/verify``: act only as the configured account."""
        answer = self._send("the key check", "POST", "/api_keys/verify", b"")
        owner = self.config.owner
        if answer.get("valid") is not True or answer.get("username") != owner:
            raise MolqError(
                "PERMISSION_DENIED",
                "The Lavas API key does not belong to the configured owner",
                owner=owner,
                actual=answer.get("username"),
            )

    def _result(
        self, action: str, method: str, path: str, payload: bytes | None
    ) -> Any:
        """The ``Result`` of an action.

        RetCode 1xxxx are authentication failures and 20001 is INVALID_PARAMS.
        Others (backend call failures, 3xxxx operation failures) may follow a
        partial effect.
        """
        envelope = self._send(action, method, path, payload)
        code = envelope.get("RetCode")
        if not isinstance(code, int):
            raise self.service.failure(action, "the answer has no RetCode")
        if code != 0:
            verdict: Verdict = "uncertain"
            if code // 10000 == 1:
                verdict = "denied"
            elif code == 20001:
                verdict = "refused"
            message = f"RetCode {code}: {envelope.get('Msg') or ''}"
            raise self.service.failure(action, message, verdict)
        return envelope.get("Result")

    def _send(
        self, call: str, method: str, path: str, payload: bytes | None
    ) -> dict[str, Any]:
        variable = self.config.api_key_env
        key = os.environ.get(variable)
        if not key:
            raise MolqError(
                "AUTH_REQUIRED",
                f"The variable {variable} with the Lavas API key is not set here",
                variable=variable,
            )
        headers = {"X-API-Key": key, "Accept": "application/json"}
        if payload is not None:
            headers["Content-Type"] = "application/json"
        status, data = self.service.request(call, method, path, payload, headers)
        if not 200 <= status < 300:
            said = data[:300].decode("utf-8", "replace")
            verdict = _HTTP.get(status, "uncertain")
            raise self.service.failure(call, f"HTTP {status} {said}", verdict, status)
        return self.service.decode(call, data)


def _has_items(value: Any) -> bool:
    return isinstance(value, list) and any(isinstance(item, dict) for item in value)
