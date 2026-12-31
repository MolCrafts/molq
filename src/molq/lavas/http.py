"""Thin client for the Lavas API (shapes confirmed from the lavas 0.12.0 SDK).

- ``/dynamic`` actions answer ``{"RetCode", "Msg", "ReqUuid", "Result"}``;
  ``RetCode != 0`` is an error and the payload is ``Result``.
- The key travels in ``X-API-Key``.
- Lists come in pages (:func:`every`).
- The internal API is plain HTTP. For ``https://`` base URLs TLS is verified
  by the system trust store, by ``ca_file``, and/or by a pin of the server's
  leaf certificate, unless ``insecure_skip_verify`` is configured (the Lavas
  manual's setting for internal services). With ``pin_sha256`` alone, the pin
  replaces CA trust and the connection is closed before any request byte is
  sent unless the pin matches.
"""

from __future__ import annotations

import hashlib
import http.client
import json
import os
import socket
import ssl
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from typing import Any
from urllib.parse import urlencode, urlsplit

from molq.errors import MolqError
from molq.lavas.config import LavasConfig

DYNAMIC_PATH = "/dynamic"
VERIFY_PATH = "/api_keys/verify"
API_KEY_HEADER = "X-API-Key"
MAX_RESPONSE = 8 * 1048576
PAGE = 100  # items asked for at once
MAX_PAGES = 100


class RequestFailure(Exception):
    """A request without a usable result; ``verdict`` says what that proves.

    - ``denied``: refused, for want of a valid key;
    - ``refused``: refused as it stands; the same request fails again;
    - ``unavailable``: it never got there and may be sent again;
    - ``uncertain``: it may have had its effect.
    """

    verdict = "uncertain"


class NotSent(RequestFailure):
    """The request never reached the server (connect, TLS or pin failure)."""

    verdict = "unavailable"


class Uncertain(RequestFailure):
    """The request was sent but no trustworthy response arrived."""


class HTTPFailure(RequestFailure):
    """The server answered with a non-success HTTP status."""

    def __init__(self, status: int, body: str) -> None:
        super().__init__(f"HTTP {status}")
        self.status = status
        self.body = body
        if status in {401, 403}:
            self.verdict = "denied"
        elif status in {400, 422}:
            self.verdict = "refused"


class ReturnFailure(RequestFailure):
    """The server answered the action with ``RetCode != 0``.

    1xxxx are authentication failures and 20001 is INVALID_PARAMS. Other codes
    (backend call failures, 3xxxx operation failures) may follow a partial effect.
    """

    def __init__(self, code: int, message: str) -> None:
        super().__init__(f"RetCode {code}: {message}")
        self.code = code
        self.message = message
        if code // 10000 == 1:
            self.verdict = "denied"
        elif code == 20001:
            self.verdict = "refused"


class MissingCredential(RequestFailure):
    """The configured API key variable is not set in this process."""

    verdict = "denied"


def tls_context(config: LavasConfig, pin: str | None) -> ssl.SSLContext:
    """Build the TLS context for an ``https://`` ``config``."""
    if config.insecure_skip_verify:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
    elif config.ca_file:
        context = ssl.create_default_context(cafile=config.ca_file)
    elif pin:
        # Chain and hostname are replaced by the exact leaf pin, checked in
        # PinnedConnection.connect before anything is sent.
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
    else:
        context = ssl.create_default_context()
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    return context


class PinnedConnection(http.client.HTTPSConnection):
    """HTTPS connection that enforces an optional leaf-certificate pin."""

    def __init__(self, host: str, port: int | None, pin: str | None, **kwargs: Any):
        super().__init__(host, port, **kwargs)
        self.pin = pin

    def connect(self) -> None:
        super().connect()
        if self.pin is None:
            return
        sock = self.sock
        der = (
            sock.getpeercert(binary_form=True)
            if isinstance(sock, ssl.SSLSocket)
            else None
        )
        actual = hashlib.sha256(der).hexdigest() if der else ""
        if actual != self.pin:
            self.close()
            raise ssl.SSLCertVerificationError(
                f"server certificate pin mismatch (got sha256 {actual or 'none'})"
            )


@contextmanager
def _cut(sock: socket.socket, deadline: float) -> Iterator[threading.Event]:
    """End the traffic of ``sock`` at ``deadline``; the event says that it did."""
    expired = threading.Event()

    def cut() -> None:
        expired.set()
        with suppress(OSError):  # Not SSLSocket's own: the reader is still in it.
            socket.socket.shutdown(sock, socket.SHUT_RDWR)

    timer = threading.Timer(max(0.0, deadline - time.monotonic()), cut)
    timer.daemon = True
    timer.start()
    try:
        yield expired
    finally:
        timer.cancel()


def exchange(
    connection: http.client.HTTPConnection,
    method: str,
    path: str,
    payload: bytes | None,
    headers: dict[str, str],
) -> tuple[int, bytes]:
    """Send one request, read the bounded answer and close the connection.

    ``connection.timeout`` bounds the whole request, however slowly it answers.

    Raises:
        NotSent: there was no connection, or not to the pinned server.
        Uncertain: the request was sent, and no whole answer came.
    """
    limit = connection.timeout or 0.0
    deadline = time.monotonic() + limit
    try:
        try:
            connection.connect()
        except OSError as error:
            raise NotSent(f"{type(error).__name__}: {error}") from None
        with _cut(connection.sock, deadline) as expired:
            late = f"no whole answer within {limit:g} seconds"
            try:
                connection.request(method, path, body=payload, headers=headers)
                response = connection.getresponse()
                data = response.read(MAX_RESPONSE + 1)
            except (OSError, http.client.HTTPException) as error:
                why = f"{type(error).__name__}: {error}"
                raise Uncertain(late if expired.is_set() else why) from None
            if expired.is_set():  # What came until then may look like an answer.
                raise Uncertain(late)
    finally:
        connection.close()
    if len(data) > MAX_RESPONSE:
        raise Uncertain(f"response exceeds {MAX_RESPONSE} bytes")
    return response.status, data


def every(ask: Callable[[int], Any], key: str) -> list[dict[str, Any]]:
    """The items of all pages of a list; ``ask`` returns the numbered page.

    Raises:
        Uncertain: some items may be missing. A part is never returned, because
            callers conclude from it that something does not exist.
    """
    items: dict[str, dict[str, Any]] = {}
    for page in range(1, MAX_PAGES + 1):
        result = ask(page)
        if not isinstance(result, dict):
            raise Uncertain(f"the answer has no {key}")
        total = result.get("Total", result.get("TotalSize"))
        # Services leave an empty list out. An answer that says anything else
        # without the list is not one of them.
        if key not in result and any(result.values()):
            raise Uncertain(f"the answer has no {key}")
        batch = result.get(key) or []
        if not all(isinstance(item, dict) and item.get("Id") for item in batch):
            raise Uncertain(f"an item of {key} has no Id")
        before = len(items)
        items = {**items, **{str(item["Id"]): item for item in batch}}
        known, grew = isinstance(total, int), len(items) > before
        if not (known and len(items) < total) and (
            len(batch) < PAGE or (known and not grew)
        ):
            return list(items.values())
        if not grew:
            break
    raise Uncertain(f"only {len(items)} of all {key} were listed")


class LavasHTTP:
    """Send one request per connection."""

    def __init__(self, config: LavasConfig) -> None:
        self.config = config
        parts = urlsplit(config.api)
        self.secure = parts.scheme == "https"
        self.context = tls_context(config, config.pin_sha256) if self.secure else None
        self.host = parts.hostname or ""
        self.port = parts.port
        self.base = parts.path.rstrip("/")

    def _headers(self) -> dict[str, str]:
        key = os.environ.get(self.config.api_key_env)
        if not key:
            raise MissingCredential(self.config.api_key_env)
        return {API_KEY_HEADER: key, "Accept": "application/json"}

    def get(self, params: dict[str, Any]) -> Any:
        """``GET /dynamic?Action=...``; returns the envelope's ``Result``."""
        path = self.base + DYNAMIC_PATH + "?" + urlencode(params)
        return _result(self._send("GET", path, None))

    def post(self, body: dict[str, Any]) -> Any:
        """``POST /dynamic``, sending ``body`` byte-for-byte as rendered."""
        payload = json.dumps(body).encode()
        return _result(self._send("POST", self.base + DYNAMIC_PATH, payload))

    def check_owner(self) -> None:
        """``POST /api_keys/verify``: act only as the configured account."""
        answer = self._send("POST", self.base + VERIFY_PATH, b"")
        owner = self.config.owner
        if answer.get("valid") is not True or answer.get("username") != owner:
            raise MolqError(
                "PERMISSION_DENIED",
                "The Lavas API key does not belong to the configured owner",
                owner=owner,
                actual=answer.get("username"),
            )

    def _connection(self) -> http.client.HTTPConnection:
        timeout = self.config.timeout_seconds
        if self.secure:
            return PinnedConnection(
                self.host,
                self.port,
                self.config.pin_sha256,
                context=self.context,
                timeout=timeout,
            )
        return http.client.HTTPConnection(self.host, self.port, timeout=timeout)

    def _send(self, method: str, path: str, payload: bytes | None) -> dict[str, Any]:
        headers = self._headers()
        if payload is not None:
            headers["Content-Type"] = "application/json"
        status, data = exchange(self._connection(), method, path, payload, headers)
        if not 200 <= status < 300:
            raise HTTPFailure(status, data[:2048].decode("utf-8", "replace"))
        return _json(data)


def _json(body: bytes) -> dict[str, Any]:
    text = body.decode("utf-8", "replace")
    try:
        decoded = json.loads(text) if text.strip() else {}
    except ValueError:
        raise Uncertain("response is not JSON") from None
    if not isinstance(decoded, dict):
        raise Uncertain("response is not a JSON object")
    return decoded


def _result(envelope: dict[str, Any]) -> Any:
    code = envelope.get("RetCode")
    if not isinstance(code, int):
        raise Uncertain("response lacks RetCode")
    if code != 0:
        raise ReturnFailure(code, str(envelope.get("Msg") or ""))
    return envelope.get("Result")
