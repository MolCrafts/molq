"""A fake Lavas API over real TLS, with a throwaway self-signed certificate."""

from __future__ import annotations

import hashlib
import json
import ssl
import subprocess
import threading
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

import pytest

KEY_ENV = "FAKE_LAVAS_TEST_KEY"
KEY = "test-key-not-a-secret"


class FakeLavas:
    """In-memory jobs; ``mode`` injects one failure for the next request."""

    def __init__(self) -> None:
        self.jobs: dict[str, dict] = {}
        self.requests: list[dict] = []
        self.mode: str | None = None
        self.state = "JOB_STATE_PENDING"

    @staticmethod
    def ok(result):
        return 200, {"RetCode": 0, "Msg": "Success", "ReqUuid": "r1", "Result": result}

    def handle(self, method: str, path: str, query: dict, body: dict | None):
        self.requests.append(
            {"method": method, "path": path, "query": query, "body": body}
        )
        if path == "/api_keys/verify":
            return 200, {"valid": True, "username": "tester", "masked_api_key": "te***"}
        action = query.get("Action") if method == "GET" else (body or {}).get("Action")
        mode, self.mode = self.mode, None
        if mode and mode.startswith("status"):
            return int(mode.removeprefix("status")), {"Message": "injected"}
        if mode == "ret20001":
            return 200, {"RetCode": 20001, "Msg": "INVALID_PARAMS", "ReqUuid": "r2"}
        if mode == "ret20003":
            return 200, {
                "RetCode": 20003,
                "Msg": "CALL_BACKEND_FAILED",
                "ReqUuid": "r3",
            }
        if action == "CreateJob":
            job = dict(body["job"])
            job.update(
                Id="job-" + uuid.uuid4().hex[:8], State=self.state, Creator="tester"
            )
            job["CreateTime"] = "2026-11-17T00:00:00Z"
            self.jobs[job["Id"]] = job
            if mode == "drop":
                return None, None
            return self.ok(job)
        if action == "ListJobs":
            criteria = json.loads(query.get("filter", "{}"))
            items = list(self.jobs.values())
            if criteria.get("id"):
                items = [j for j in items if j["Id"] in criteria["id"]]
            if criteria.get("name"):
                items = [j for j in items if criteria["name"] in j["Name"]]
            if criteria.get("label"):
                key, _, value = criteria["label"].partition("=")
                items = [j for j in items if j.get("Labels", {}).get(key) == value]
            return self.ok({"Jobs": items, "Total": len(items)})
        if action == "CancelJob":
            if mode == "drop":
                return None, None
            job = self.jobs[body["id"]]
            job["State"] = "JOB_STATE_CANCELLED"
            return self.ok(job)
        return 200, {"RetCode": 20001, "Msg": "unknown action"}


def _handler(fake: FakeLavas):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def _serve(self, body):
            if self.headers.get("X-API-Key") != KEY:
                self.send_response(401)
                self.end_headers()
                return
            parts = urlsplit(self.path)
            query = {k: v[0] for k, v in parse_qs(parts.query).items()}
            status, payload = fake.handle(self.command, parts.path, query, body)
            if status is None:
                self.close_connection = True
                self.connection.shutdown(2)
                return
            data = json.dumps(payload).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            self._serve(None)

        def do_POST(self):
            length = int(self.headers.get("Content-Length", 0))
            raw = self.rfile.read(length)
            self._serve(json.loads(raw) if raw else None)

    return Handler


@pytest.fixture(scope="session")
def certificate(tmp_path_factory):
    folder = tmp_path_factory.mktemp("tls")
    cert, key = folder / "cert.pem", folder / "key.pem"
    subprocess.run(
        ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2"]
        + ["-keyout", str(key), "-out", str(cert), "-subj", "/CN=localhost"]
        + ["-addext", "subjectAltName=DNS:localhost"],
        check=True,
        capture_output=True,
    )
    der = ssl.PEM_cert_to_DER_cert(cert.read_text())
    return cert, key, hashlib.sha256(der).hexdigest()


@pytest.fixture(params=["https", "http"])
def lavas(request, certificate, monkeypatch):
    cert, key, pin = certificate
    fake = FakeLavas()
    server = ThreadingHTTPServer(("127.0.0.1", 0), _handler(fake))
    if request.param == "https":
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(cert, key)
        server.socket = context.wrap_socket(server.socket, server_side=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    monkeypatch.setenv(KEY_ENV, KEY)
    fake.config = {
        "api": f"{request.param}://localhost:{server.server_address[1]}",
        "api_key_env": KEY_ENV,
        "resource_group": "cpu",
        "user_group": "molq-test",
        "storage": {
            "types": ["shared"],
            "exclude_mount_paths": ["/scratch"],
            "shared_roots": ["/shared"],
            "mount_paths": ["/shared", "/scratch", "/home"],
        },
        "ttl_seconds": 3600,
        "timeout_seconds": 5,
    }
    if request.param == "https":
        fake.config["ca_file"] = str(cert)
    fake.scheme = request.param
    fake.pin = pin
    yield fake
    server.shutdown()
    server.server_close()
