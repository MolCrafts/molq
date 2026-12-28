"""RPC codec and native connection management; no molq business behavior."""

from __future__ import annotations

import subprocess
import threading
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

from molq.client.binary import own_process_group, serve_command
from molq.client.codec import (
    GRACE,
    MAX_FRAME,
    call_limit,
    connection_error,
    decode_frame,
    encode_request,
    is_event,
    positive_timeout,
    proxy_for,
    response_result,
    validate_connection,
    validate_hello,
)
from molq.errors import MolqError
from molq.protocol import mutations


class Wire:
    """One stdio session or an explicit authenticated HTTP endpoint."""

    def __init__(
        self,
        *,
        endpoint: str | None = None,
        registry: Path | str | None = None,
        config: Path | str | None = None,
        token: str | None = None,
        timeout: float = 130,
        registry_id: str | None = None,
    ):
        validate_connection(endpoint, token, registry_id, config, registry)
        self.config = config
        self.endpoint = endpoint
        self.registry = registry
        self.token = token
        self.timeout = positive_timeout(timeout)
        self.registry_id = registry_id
        self.process: subprocess.Popen | None = None
        self.leaving = False  # Interrupted while serve works on a mutation.
        self.sequence = 0
        self.lock = threading.Lock()
        self.hello: dict | None = None

    def _start(self) -> subprocess.Popen:
        if self.process is None:
            # stdout is protocol-only; stderr is diagnostic and cannot fill a pipe.
            self.process = subprocess.Popen(
                serve_command(self.config, self.registry),
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=None,
                **own_process_group(),
            )
        if self.leaving or self.process.poll() is not None:
            raise MolqError(
                "RUNTIME_UNAVAILABLE",
                "RPC session is closed; close before reconnecting",
            )
        return self.process

    def connect(self) -> dict:
        """Verify optional registry identity before any business call."""
        if self.hello is None:
            hello = self._request("molq.hello", {})
            validate_hello(hello)
            if self.registry_id and hello["registry_id"] != self.registry_id:
                raise MolqError(
                    "REGISTRY_MISMATCH", "Endpoint serves a different registry"
                )
            self.hello = hello
        return self.hello

    def call(self, method: str, params: dict | None = None) -> Any:
        """Send one operation without renderer, defaults merge or state logic."""
        with self.lock:
            params = {} if params is None else params
            encode_request(method, params, self.sequence + 1)
            if method != "molq.hello":
                self.connect()
            return self._request(method, params)

    def _request(self, method: str, params: dict) -> Any:
        self.sequence += 1
        data = encode_request(method, params, self.sequence)
        mutation = method in mutations()
        limit = call_limit(self.timeout, params)
        try:
            if self.endpoint:
                frame = self._post(self.endpoint, data, limit)
            else:
                frame = self._exchange(self._start(), data, limit, mutation)
            return response_result(decode_frame(frame), self.sequence)
        except (OSError, ValueError, KeyError, TypeError, RecursionError) as exc:
            self._kill()
            raise connection_error(exc, uncertain=mutation) from exc

    def _post(self, endpoint: str, data: bytes, limit: float) -> bytes:
        headers = {"Content-Type": "application/json"}
        if self.token:
            headers["Authorization"] = "Bearer " + self.token
        request = urllib.request.Request(
            endpoint.rstrip("/") + "/rpc", data=data, headers=headers
        )
        proxy = proxy_for(endpoint)
        opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({request.type: proxy} if proxy else {})
        )
        try:
            with opener.open(request, timeout=limit) as response:
                return response.read(MAX_FRAME + 1)
        except urllib.error.HTTPError as answer:
            return answer.read(MAX_FRAME + 1)

    def _exchange(
        self, process: subprocess.Popen, data: bytes, limit: float, mutation: bool
    ) -> bytes:
        """Write one request and read its answer within the limit.

        Both happen in one thread: either can block for good, and Windows has no
        deadline for an ordinary pipe.
        """
        stdin, stdout = process.stdin, process.stdout
        assert stdin and stdout
        sent = threading.Event()
        answer: list[bytes | BaseException] = []

        def exchange() -> None:
            try:
                stdin.write(data + b"\n")
                stdin.flush()
                sent.set()
                while True:
                    frame = stdout.readline(MAX_FRAME + 2).removesuffix(b"\n")
                    if not frame:
                        raise OSError("The serve process ended")
                    if not is_event(decode_frame(frame)):
                        answer.append(frame)
                        return
            except BaseException as exc:
                answer.append(exc)

        thread = threading.Thread(target=exchange, daemon=True)
        thread.start()
        try:
            thread.join(limit)
        except BaseException:  # KeyboardInterrupt.
            # Nobody reads the answer any more, so the session is over.
            if mutation and sent.is_set():
                self.leaving = True
            else:
                self._kill()
            raise
        if thread.is_alive():
            self._kill()
            thread.join(5)
            raise TimeoutError("No answer in time")
        if isinstance(answer[0], BaseException):
            raise answer[0]
        return answer[0]

    def _kill(self) -> None:
        if self.process and self.process.poll() is None:
            try:
                self.process.kill()
                self.process.wait(timeout=5)
            except (OSError, subprocess.TimeoutExpired):
                pass

    def close(self) -> None:
        """Close only this session; accepted jobs and user SSH masters survive."""
        process, self.process, self.hello = self.process, None, None
        leaving, self.leaving = self.leaving, False
        if process is None:
            return
        if process.stdin:
            try:
                process.stdin.close()
            except OSError:
                pass  # It has ended already.
        try:
            process.wait(timeout=GRACE if leaving else self.timeout)
        except subprocess.TimeoutExpired:
            if leaving:
                return  # It finishes the mutation and ends by itself.
            process.kill()
            process.wait(timeout=5)
        if process.stdout:
            process.stdout.close()
