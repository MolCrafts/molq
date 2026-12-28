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

import hashlib
import http.client
import json
import os
import ssl
from typing import Any
from urllib.parse import urlencode, urlsplit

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

    def verify_key(self) -> dict[str, Any]:
        """``POST /api_keys/verify`` (read-only; plain JSON, no envelope)."""
        return self._send("POST", self.base + VERIFY_PATH, b"")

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
        connection = self._connection()
        try:
            try:
                connection.connect()
            except (OSError, ssl.SSLError) as error:
                raise NotSent(f"{type(error).__name__}: {error}") from None
            try:
                connection.request(method, path, body=payload, headers=headers)
                response = connection.getresponse()
                data = response.read(MAX_RESPONSE + 1)
            except (OSError, http.client.HTTPException) as error:
                raise Uncertain(f"{type(error).__name__}: {error}") from None
        finally:
            connection.close()
        if len(data) > MAX_RESPONSE:
            raise Uncertain(f"response exceeds {MAX_RESPONSE} bytes")
        if not 200 <= response.status < 300:
            raise HTTPFailure(response.status, data[:2048].decode("utf-8", "replace"))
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
        raise ReturnFailure(
            code, str(envelope.get("Msg") or ""), envelope.get("ReqUuid")
        )
    return envelope.get("Result")
