"""One bounded HTTP request to a service of the site, over plain HTTP or TLS.

For ``https://`` URLs the server is verified by the system trust store, by
``ca_file``, and/or by a pin of its leaf certificate, unless
``insecure_skip_verify`` is configured (the Lavas manual's setting for internal
services). With a pin alone, the pin replaces CA trust and the connection is
closed before any request byte is sent unless the pin matches.
"""

from __future__ import annotations

import hashlib
import http.client
import json
import socket
import ssl
import threading
import time
from collections.abc import Iterator, Mapping
from contextlib import contextmanager, suppress
from typing import Any
from urllib.parse import urlsplit

from molq.lavas.config import LavasConfig
from molq.lavas.failures import RequestFailure, Verdict

MAX_RESPONSE = 8 * 1048576


class Service:
    """A server of the site, asked with one connection per request.

    Args:
        name: What errors call it.
        url: Its base URL.
        pin: SHA-256 of its certificate, if that is to be checked.
        config: The TLS settings and the limit of a request.
        unavailable: The kind of an error that may go away by itself.
    """

    def __init__(
        self,
        name: str,
        url: str,
        pin: str | None,
        config: LavasConfig,
        unavailable: str,
    ) -> None:
        self.name = name
        self.unavailable = unavailable
        self.seconds = config.timeout_seconds
        self.pin = pin
        parts = urlsplit(url)
        self.host, self.port = parts.hostname or "", parts.port
        self.base = parts.path.rstrip("/")
        self.context = _tls(config, pin) if parts.scheme == "https" else None

    def failure(
        self,
        call: str,
        detail: str,
        verdict: Verdict = "uncertain",
        status: int | None = None,
    ) -> RequestFailure:
        """An error of this service, for the caller to raise."""
        return RequestFailure(
            self.name, call, self.unavailable, detail, verdict=verdict, status=status
        )

    def request(
        self,
        call: str,
        method: str,
        path: str,
        payload: bytes | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> tuple[int, bytes]:
        """Send one request and read the bounded answer.

        ``timeout_seconds`` bounds the whole of it, however slowly it answers.

        Raises:
            RequestFailure: ``unsent`` without a connection to the right server,
                ``uncertain`` without a whole answer.
        """
        connection = self._connection()
        deadline = time.monotonic() + self.seconds
        late = f"no whole answer within {self.seconds:g} seconds"
        try:
            try:
                connection.connect()
            except OSError as error:
                raise self.failure(call, _named(error), "unsent") from None
            with _cut(connection.sock, deadline) as expired:
                try:
                    connection.request(
                        method, self.base + path, body=payload, headers=headers or {}
                    )
                    response = connection.getresponse()
                    data = response.read(MAX_RESPONSE + 1)
                except (OSError, http.client.HTTPException) as error:
                    cause = late if expired.is_set() else _named(error)
                    raise self.failure(call, cause) from None
                if expired.is_set():  # What came until then may look like an answer.
                    raise self.failure(call, late)
        finally:
            connection.close()
        if len(data) > MAX_RESPONSE:
            raise self.failure(call, f"response exceeds {MAX_RESPONSE} bytes")
        return response.status, data

    def decode(self, call: str, data: bytes) -> dict[str, Any]:
        """The JSON object of an answer; nothing at all is an empty one."""
        try:
            decoded = json.loads(data) if data.strip() else {}
        except ValueError:
            raise self.failure(call, "the answer is not JSON") from None
        if not isinstance(decoded, dict):
            raise self.failure(call, "the answer is not a JSON object")
        return decoded

    def _connection(self) -> http.client.HTTPConnection:
        if self.context is None:
            return http.client.HTTPConnection(
                self.host, self.port, timeout=self.seconds
            )
        return _Pinned(
            self.host,
            self.port,
            self.pin,
            context=self.context,
            timeout=self.seconds,
        )


def _named(error: Exception) -> str:
    return f"{type(error).__name__}: {error}"


def _tls(config: LavasConfig, pin: str | None) -> ssl.SSLContext:
    if config.ca_file:
        context = ssl.create_default_context(cafile=config.ca_file)
    else:
        context = ssl.create_default_context()
        if config.insecure_skip_verify or pin:
            # The pin replaces chain and hostname; _Pinned.connect checks it
            # before anything is sent.
            context.check_hostname = False
            context.verify_mode = ssl.CERT_NONE
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    return context


class _Pinned(http.client.HTTPSConnection):
    """HTTPS connection that enforces an optional leaf-certificate pin."""

    def __init__(self, host: str, port: int | None, pin: str | None, **kwargs: Any):
        super().__init__(host, port, **kwargs)
        self.pin = pin

    def connect(self) -> None:
        super().connect()
        if self.pin is None:
            return
        der = (
            self.sock.getpeercert(binary_form=True)
            if isinstance(self.sock, ssl.SSLSocket)
            else None
        )
        actual = hashlib.sha256(der).hexdigest() if der else "none"
        if actual != self.pin:
            self.close()
            raise ssl.SSLCertVerificationError(
                f"server certificate pin mismatch (got sha256 {actual})"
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
