"""Native async RPC connection; no Scheduler/registry imports."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

from aiohttp import ClientError, ClientSession, ClientTimeout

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


class AsyncWire:
    """Bounded asyncio stdio or aiohttp connection to the same public contract."""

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
        self.registry, self.token, self.timeout, self.registry_id = (
            registry,
            token,
            positive_timeout(timeout),
            registry_id,
        )
        self.process: asyncio.subprocess.Process | None = None
        self.leaving = False  # The session is over; serve may still work.
        self.sequence = 0
        self.hello: dict | None = None
        self.lock = asyncio.Lock()
        self.session: ClientSession | None = None

    async def connect(self) -> dict:
        """Verify registry identity before sending a business operation."""
        if self.hello is None:
            hello = await self._request("molq.hello", {})
            validate_hello(hello)
            if self.registry_id and hello["registry_id"] != self.registry_id:
                raise MolqError(
                    "REGISTRY_MISMATCH", "Endpoint serves a different registry"
                )
            self.hello = hello
        return self.hello

    async def call(self, method: str, params: dict | None = None) -> Any:
        """Send a wire request without duplicating business semantics."""
        async with self.lock:
            params = {} if params is None else params
            encode_request(method, params, self.sequence + 1)
            if method != "molq.hello":
                await self.connect()
            return await self._request(method, params)

    async def _request(self, method: str, params: dict) -> Any:
        self.sequence += 1
        data = encode_request(method, params, self.sequence)
        mutation = method in mutations()
        sent = False
        try:
            async with asyncio.timeout(call_limit(self.timeout, params)):
                if self.endpoint:
                    frame = await self._post(self.endpoint, data)
                else:
                    process = await self._start()
                    assert process.stdin and process.stdout
                    process.stdin.write(data + b"\n")
                    await process.stdin.drain()
                    sent = True
                    frame = await self._read(process.stdout)
                return response_result(decode_frame(frame), self.sequence)
        except asyncio.CancelledError:
            # An unread response cannot be reused by the next request. Keep the
            # dead session until explicit close: never restart an uncertain call.
            await self._leave(finish=mutation and sent)
            raise
        except (
            ClientError,
            OSError,
            ValueError,
            KeyError,
            TypeError,
            RecursionError,
        ) as exc:
            await self._leave(finish=False)
            raise connection_error(exc, uncertain=mutation) from exc

    async def _post(self, endpoint: str, data: bytes) -> bytes:
        if self.session is None:
            # The caller has the deadline. trust_env would also replace the token
            # with what .netrc has for this host.
            self.session = ClientSession(timeout=ClientTimeout(total=None))
        headers = {"Content-Type": "application/json"}
        if self.token:
            headers["Authorization"] = "Bearer " + self.token
        async with self.session.post(
            endpoint.rstrip("/") + "/rpc",
            data=data,
            headers=headers,
            proxy=proxy_for(endpoint),
        ) as response:
            frame = bytearray()
            async for chunk in response.content.iter_chunked(65536):
                frame.extend(chunk)
                if len(frame) > MAX_FRAME:
                    raise OSError("RPC response exceeds 1 MiB")
            return bytes(frame)

    async def _start(self) -> asyncio.subprocess.Process:
        if self.process is None:
            self.process = await asyncio.create_subprocess_exec(
                *serve_command(self.config, self.registry),
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                limit=MAX_FRAME + 1,
                **own_process_group(),
            )
        if self.leaving or self.process.returncode is not None:
            raise MolqError(
                "RUNTIME_UNAVAILABLE",
                "RPC session is closed; close before reconnecting",
            )
        return self.process

    async def _read(self, stdout: asyncio.StreamReader) -> bytes:
        while True:
            frame = (await stdout.readline()).removesuffix(b"\n")
            if not frame:
                raise OSError("The serve process ended")
            if not is_event(decode_frame(frame)):
                return frame

    async def _leave(self, *, finish: bool) -> None:
        """End a session whose answer nobody reads any more.

        With finish, serve may end the mutation it has received. The event loop
        kills its children when it closes, so this waits a moment for that.
        """
        process = self.process
        if process is None or process.returncode is not None:
            return
        self.leaving = True
        if finish and process.stdin:
            process.stdin.close()
            try:
                await asyncio.wait_for(process.wait(), GRACE)
            except TimeoutError:
                pass
            return
        process.kill()
        await asyncio.shield(process.wait())

    async def close(self) -> None:
        """Close this client session without touching accepted allocations."""
        if self.session is not None:
            await self.session.close()
            self.session = None
        process, self.process, self.hello = self.process, None, None
        leaving, self.leaving = self.leaving, False
        if process is None or process.returncode is not None:
            return
        if process.stdin:
            process.stdin.close()
        try:
            await asyncio.wait_for(process.wait(), GRACE if leaving else self.timeout)
        except TimeoutError:
            if leaving:
                return  # It finishes the mutation and ends by itself.
            process.kill()
            await process.wait()
