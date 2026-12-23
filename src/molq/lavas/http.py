"""Thin client for the Lavas API (shapes confirmed from the lavas 0.12.0 SDK).

- ``/dynamic`` actions answer ``{"RetCode", "Msg", "ReqUuid", "Result"}``;
  ``RetCode != 0`` is an error and the payload is ``Result``.
- The key travels in ``X-API-Key``.
- The internal API is plain HTTP. For ``https://`` base URLs TLS is verified
  by the system trust store, by ``ca_file``, and/or by a pin of the server's
  leaf certificate, unless ``insecure_skip_verify`` is configured (the Lavas
  manual's setting for internal services). With ``pin_sha256`` alone, the pin
  replaces CA trust and the connection is closed before any request byte is
  sent unless the pin matches.
"""

from __future__ import annotations

import base64
import hashlib
import http.client
import json
import os
import ssl
import uuid
from typing import Any, BinaryIO
from urllib.parse import quote, urlencode, urlsplit

from molq.lavas.config import LavasConfig

DYNAMIC_PATH = "/dynamic"
VERIFY_PATH = "/api_keys/verify"
API_KEY_HEADER = "X-API-Key"
MAX_RESPONSE = 8 * 1048576


class NotSent(Exception):
    """The request never reached the server (connect, TLS or pin failure)."""


class Uncertain(Exception):
    """The request was sent but no trustworthy response arrived."""


class HTTPFailure(Exception):
    """The server answered with a non-success HTTP status."""

    def __init__(self, status: int, body: str) -> None:
        super().__init__(f"HTTP {status}")
        self.status = status
        self.body = body


class ReturnFailure(Exception):
    """The server answered the action with ``RetCode != 0``."""

    def __init__(self, code: int, message: str, request_id: str | None) -> None:
        super().__init__(f"RetCode {code}: {message}")
        self.code = code
        self.message = message
        self.request_id = request_id

    def rejected(self) -> bool:
        """Codes that prove the action was refused before taking effect.

        1xxxx are authentication failures and 20001 is INVALID_PARAMS. Other
        codes (backend call failures, 3xxxx operation failures) may follow a
        partial effect, so mutations treat them as outcome-unknown.
        """
        return self.code // 10000 == 1 or self.code == 20001


class MissingCredential(Exception):
    """The configured API key variable is not set in this process."""


def tls_context(config: LavasConfig) -> ssl.SSLContext:
    """Build the TLS context for an ``https://`` ``config``."""
    if config.insecure_skip_verify:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
    elif config.ca_file:
        context = ssl.create_default_context(cafile=config.ca_file)
    elif config.pin_sha256:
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


class LavasHTTP:
    """Send one request per connection."""

    def __init__(self, config: LavasConfig) -> None:
        self.config = config
        parts = urlsplit(config.api)
        self.secure = parts.scheme == "https"
        self.context = tls_context(config) if self.secure else None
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
        return _result(_json(self._send("GET", path, None)))

    def post(self, body: dict[str, Any]) -> Any:
        """``POST /dynamic``, sending ``body`` byte-for-byte as rendered."""
        payload = json.dumps(body).encode()
        return _result(_json(self._send("POST", self.base + DYNAMIC_PATH, payload)))

    def verify_key(self) -> dict[str, Any]:
        """``POST /api_keys/verify`` (read-only; plain JSON, no envelope)."""
        return _json(self._send("POST", self.base + VERIFY_PATH, b""))

    # -- sandbox runtime (paths below the sandbox's Status.Endpoint) ----------

    def _sandbox_path(self, endpoint: str, path: str) -> str:
        base = "/" + endpoint.strip("/") + "/"
        return self.base + base + path.lstrip("/")

    def sandbox_exec(
        self, endpoint: str, command: str, timeout: float
    ) -> tuple[str, str, int]:
        """Run ``command`` (a shell string) and return stdout, stderr, exit code.

        ``POST <endpoint>/execute/stream/v2`` with ``{"command"}`` answers
        NDJSON events (``stdout``/``stderr`` chunks in ``data_base64``, one
        ``exit`` event with ``exit_code``). A runtime without protocol v2
        (404/405) is asked ``/execute/stream``, whose chunks carry text in
        ``data``.
        """
        payload = json.dumps({"command": command}).encode()
        headers = {"Accept": "application/x-ndjson"}
        try:
            response = self._send(
                "POST",
                self._sandbox_path(endpoint, "execute/stream/v2"),
                payload,
                headers=headers,
                timeout=timeout,
            )
            version = 2
        except HTTPFailure as error:
            if error.status not in (404, 405):
                raise
            response = self._send(
                "POST",
                self._sandbox_path(endpoint, "execute/stream"),
                payload,
                headers=headers,
                timeout=timeout,
            )
            version = 1
        return _events(response.body, version)

    def sandbox_upload(
        self, endpoint: str, name: str, data: bytes, timeout: float
    ) -> None:
        """``POST <endpoint>/upload`` (multipart ``file``) into the runtime workdir."""
        boundary = "molq-" + uuid.uuid4().hex
        head = (
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="file"; filename="{name}"\r\n'
            "Content-Type: application/octet-stream\r\n\r\n"
        ).encode()
        body = head + data + f"\r\n--{boundary}--\r\n".encode()
        self._send(
            "POST",
            self._sandbox_path(endpoint, "upload"),
            body,
            headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
            timeout=timeout,
        )

    def sandbox_download(
        self, endpoint: str, name: str, sink: BinaryIO, limit: int, timeout: float
    ) -> int:
        """``GET <endpoint>/download/<name>`` (relative to the runtime workdir)."""
        path = self._sandbox_path(endpoint, "download/" + quote(name, safe=""))
        return self._send(
            "GET", path, None, timeout=timeout, sink=sink, limit=limit
        ).size

    def _connection(self, timeout: float) -> http.client.HTTPConnection:
        if self.secure:
            return PinnedConnection(
                self.host,
                self.port,
                self.config.pin_sha256,
                context=self.context,
                timeout=timeout,
            )
        return http.client.HTTPConnection(self.host, self.port, timeout=timeout)

    def _send(
        self,
        method: str,
        path: str,
        payload: bytes | None,
        headers: dict[str, str] | None = None,
        timeout: float | None = None,
        sink: BinaryIO | None = None,
        limit: int = MAX_RESPONSE,
    ) -> Response:
        merged = self._headers()
        if payload is not None:
            merged["Content-Type"] = "application/json"
        merged.update(headers or {})
        connection = self._connection(timeout or self.config.timeout_seconds)
        size = 0
        data = b""
        try:
            try:
                connection.connect()
            except (OSError, ssl.SSLError) as error:
                raise NotSent(f"{type(error).__name__}: {error}") from None
            try:
                connection.request(method, path, body=payload, headers=merged)
                response = connection.getresponse()
                if sink is None or not 200 <= response.status < 300:
                    data = response.read(limit + 1)
                    size = len(data)
                else:
                    while chunk := response.read(1048576):
                        size += len(chunk)
                        if size > limit:
                            break
                        sink.write(chunk)
            except (OSError, http.client.HTTPException) as error:
                raise Uncertain(f"{type(error).__name__}: {error}") from None
        finally:
            connection.close()
        if size > limit:
            raise Uncertain(f"response exceeds {limit} bytes")
        if not 200 <= response.status < 300:
            raise HTTPFailure(response.status, data[:2048].decode("utf-8", "replace"))
        return Response(data, size)


class Response:
    """A successful HTTP response: its body (unless streamed) and size."""

    def __init__(self, body: bytes, size: int) -> None:
        self.body = body
        self.size = size


def _json(response: Response) -> dict[str, Any]:
    text = response.body.decode("utf-8", "replace")
    try:
        decoded = json.loads(text) if text.strip() else {}
    except ValueError:
        raise Uncertain("response is not JSON") from None
    if not isinstance(decoded, dict):
        raise Uncertain("response is not a JSON object")
    return decoded


def _field(event: dict[str, Any], snake: str) -> Any:
    pascal = "".join(part.capitalize() for part in snake.split("_"))
    return event.get(snake, event.get(pascal))


def _events(body: bytes, version: int) -> tuple[str, str, int]:
    """Aggregate an execution event stream (SDK ``CommandExecutor``)."""
    out: dict[str, bytearray] = {"stdout": bytearray(), "stderr": bytearray()}
    for line in body.split(b"\n"):
        if not line.strip():
            continue
        try:
            event = json.loads(line)
        except ValueError:
            raise Uncertain("invalid execution event") from None
        if not isinstance(event, dict):
            raise Uncertain("invalid execution event")
        kind = str(_field(event, "type") or "").lower()
        if kind in out:
            if version == 2:
                encoded = _field(event, "data_base64")
                try:
                    out[kind] += base64.b64decode(encoded or "", validate=True)
                except (ValueError, TypeError):
                    raise Uncertain("invalid execution output chunk") from None
            else:
                out[kind] += str(_field(event, "data") or "").encode()
        elif kind == "exit":
            code = _field(event, "exit_code")
            error = _field(event, "runtime_error")
            if not isinstance(code, int) or isinstance(code, bool):
                raise Uncertain("exit event without exit_code")
            if error:
                message = (
                    error.get("message", error.get("Message", ""))
                    if isinstance(error, dict)
                    else error
                )
                out["stderr"] += f"sandbox runtime error: {message}".encode()
            return (
                out["stdout"].decode("utf-8", "replace"),
                out["stderr"].decode("utf-8", "replace"),
                code,
            )
    raise Uncertain("execution stream ended without exit event")


def _result(envelope: dict[str, Any]) -> Any:
    code = envelope.get("RetCode")
    if not isinstance(code, int):
        raise Uncertain("response lacks RetCode")
    if code != 0:
        raise ReturnFailure(
            code, str(envelope.get("Msg") or ""), envelope.get("ReqUuid")
        )
    return envelope.get("Result")
