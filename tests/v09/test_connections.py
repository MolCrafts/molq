"""How the clients reach serve: deadlines, interruptions, proxies and binaries."""

import asyncio
import json
import os
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from molq import AsyncMolq, JobSpec, Molq, MolqError, Path
from molq.client import codec
from molq.client.async_wire import AsyncWire
from molq.client.binary import executable
from molq.client.wire import Wire

posix = pytest.mark.skipif(sys.platform == "win32", reason="POSIX processes")


class Answering(BaseHTTPRequestHandler):
    """Answer molq.hello, and every other method with its name."""

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.seen.append(self.path)
        result = {"registry_id": "r"} if request["method"] == "molq.hello" else True
        body = json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result})
        self.send_response(200)
        self.end_headers()
        self.wfile.write(body.encode())

    def log_message(self, *args):
        pass


@pytest.fixture
def http_server():
    server = HTTPServer(("127.0.0.1", 0), Answering)
    server.seen = []
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server
    server.shutdown()
    server.server_close()


def ask(wire_type, method="clusters.list", params=None, **options):
    """Make one call with either wire."""
    if wire_type is Wire:
        wire = Wire(**options)
        try:
            return wire.call(method, params)
        finally:
            wire.close()

    async def scenario():
        wire = AsyncWire(**options)
        try:
            return await wire.call(method, params)
        finally:
            await wire.close()

    return asyncio.run(scenario())


@pytest.mark.parametrize("wire_type", [Wire, AsyncWire])
def test_a_proxy_never_sees_a_loopback_endpoint(monkeypatch, http_server, wire_type):
    for name in ("http_proxy", "HTTP_PROXY"):
        monkeypatch.setenv(name, "http://127.0.0.1:9")
    for name in ("no_proxy", "NO_PROXY"):
        monkeypatch.delenv(name, raising=False)
    endpoint = f"http://127.0.0.1:{http_server.server_port}"
    assert ask(wire_type, endpoint=endpoint, token="secret") is True


@pytest.mark.parametrize("wire_type", [Wire, AsyncWire])
def test_the_environment_names_the_proxy_of_other_hosts(
    monkeypatch, http_server, wire_type
):
    proxy = f"http://127.0.0.1:{http_server.server_port}"
    for name in ("http_proxy", "HTTP_PROXY"):
        monkeypatch.setenv(name, proxy)
    for name in ("no_proxy", "NO_PROXY"):
        monkeypatch.delenv(name, raising=False)
    assert ask(wire_type, endpoint="http://molq.invalid:8000") is True
    assert http_server.seen[0] == "http://molq.invalid:8000/rpc"


@pytest.mark.parametrize("wire_type", [Wire, AsyncWire])
def test_a_failed_connection_says_why(wire_type):
    with pytest.raises(MolqError) as caught:
        ask(wire_type, endpoint="http://127.0.0.1:9")
    assert caught.value.kind == "RUNTIME_UNAVAILABLE"
    assert caught.value.context["detail"]


def test_a_call_may_take_as_long_as_it_asks_for():
    assert codec.call_limit(130, {"timeout_seconds": 600}) == 615
    assert codec.call_limit(130, {"timeout_seconds": 5}) == 130
    assert codec.call_limit(130, {}) == 130


@pytest.mark.parametrize("client", [Molq, AsyncMolq])
def test_a_named_configuration_must_exist(tmp_path, client):
    missing = tmp_path / "config.json"

    async def scenario():
        mq = client(config=missing, registry=tmp_path / "registry.db")
        answer = mq.rpc("molq.hello")
        return await answer if client is AsyncMolq else answer

    with pytest.raises(MolqError) as caught:
        asyncio.run(scenario())
    assert caught.value.kind == "INVALID_INPUT"
    assert caught.value.context["path"] == str(missing)


def test_the_default_configuration_names_the_binary(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    own = executable()
    default = tmp_path / ".molcrafts" / "molq" / "config.json"
    default.parent.mkdir(parents=True)
    default.write_text('{"client": {"executable": "/opt/molq"}}')
    assert executable() == "/opt/molq"
    other = tmp_path / "other.json"
    other.write_text("{}")
    assert executable(other) == own


def stub(tmp_path, script):
    """Return a configuration whose molq is a Python script."""
    program = tmp_path / "molq"
    program.write_text(f"#!{sys.executable}\n{script}")
    program.chmod(0o700)
    config = tmp_path / "config.json"
    config.write_text(json.dumps({"client": {"executable": str(program)}}))
    return config


HELLO = """
import json, os, sys, time
def answer(result):
    request = json.loads(sys.stdin.readline())
    print(json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}), flush=True)
answer({"registry_id": "r"})
"""


@posix
@pytest.mark.parametrize("wire_type", [Wire, AsyncWire])
def test_the_deadline_covers_a_blocked_write(tmp_path, wire_type):
    config = stub(tmp_path, HELLO + "time.sleep(60)\n")
    started = time.monotonic()
    with pytest.raises(MolqError) as caught:
        ask(
            wire_type,
            "clusters.get",
            {"cluster": "x" * 1_000_000},
            config=config,
            timeout=3,
        )
    assert caught.value.kind == "RUNTIME_UNAVAILABLE"
    assert time.monotonic() - started < 20


@posix
def test_closing_after_the_peer_has_ended_raises_nothing(tmp_path):
    wire = Wire(config=stub(tmp_path, HELLO))
    wire.connect()
    wire.process.wait(timeout=10)
    wire.process.stdin.write(b"left in the buffer")
    wire.close()
    assert wire.process is None


INTERRUPTED = """
import asyncio, signal, sys, threading
from molq.client.async_wire import AsyncWire
from molq.client.wire import Wire
import os, time
config, marker, kind = sys.argv[1:]
# A shell starts its background jobs with SIGINT ignored.
signal.signal(signal.SIGINT, signal.default_int_handler)
def interrupt():
    while not os.path.exists(marker + ".started"):
        time.sleep(0.01)
    os.killpg(os.getpgrp(), signal.SIGINT)
threading.Thread(target=interrupt, daemon=True).start()
if kind == "sync":
    wire = Wire(config=config)
    try:
        wire.call("jobs.submit", {})
    finally:
        wire.close()
else:
    async def main():
        wire = AsyncWire(config=config)
        try:
            await wire.call("jobs.submit", {})
        finally:
            await wire.close()
    asyncio.run(main())
"""


@posix
@pytest.mark.parametrize("kind", ["sync", "async"])
def test_ctrl_c_lets_serve_finish_a_mutation(tmp_path, kind):
    marker = tmp_path / "submitted"
    config = stub(
        tmp_path,
        HELLO
        + "sys.stdin.readline()\n"
        + f"open({str(marker)!r} + '.started', 'w').close()\n"
        + "time.sleep(1)\n"
        + f"open({str(marker)!r}, 'w').close()\n",
    )
    client = subprocess.run(
        [sys.executable, "-c", INTERRUPTED, str(config), str(marker), kind],
        stderr=subprocess.PIPE,
        process_group=0,
        env={**os.environ},
        timeout=30,
    )
    assert b"KeyboardInterrupt" in client.stderr
    assert marker.exists()


@posix
def test_pages_changes_and_touch_reach_the_service(tmp_path):
    root = tmp_path.resolve()
    with Molq(registry=root / "registry.db") as mq:
        mq.clusters.register(name="local", scheduler="shell")
        local = mq.cluster("local")
        jobs = [
            local.submit(JobSpec.argv(["sleep", "5"]), project_root=root)
            for _ in range(3)
        ]
        try:
            first = local.list(project_root=root, limit=2)
            rest = local.list(project_root=root, limit=2, after=first["next_after"])
            pages = first["snapshots"] + rest["snapshots"]
            assert len(first["snapshots"]) == 2 and rest["next_after"] is None
            assert sorted(item["ref"]["native_id"] for item in pages) == sorted(
                job.ref["native_id"] for job in jobs
            )
            observed = local.observe(project_root=root, changes_only=True)
            assert observed["snapshots"] == [] and observed["cursor"]
        finally:
            for job in jobs:
                job.cancel()
        made = Path(f"local:{root.as_posix()}/private", molq=mq)
        made.touch(mode=0o600)
        assert made.stat().st_mode & 0o777 == 0o600
