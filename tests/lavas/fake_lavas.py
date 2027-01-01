"""A fake Lavas API (devboxes, ImageBuild) and Harbor, over plain HTTP and TLS.

The same server answers Harbor's anonymous artifact API below ``/api/v2.0/``.
Fixtures do not prove real Lavas works.
"""

from __future__ import annotations

import hashlib
import json
import ssl
import subprocess
import threading
import uuid
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qsl, unquote, urlsplit

import pytest

KEY_ENV = "FAKE_LAVAS_TEST_KEY"
KEY = "test-key-not-a-secret"
OWNER = "tester"
SECRET = "devbox-password-not-a-secret"
NOT_FOUND = "[rpc error: code = NotFound desc = mongodb document not found]"


class FakeLavas:
    """In-memory Lavas; ``mode`` injects one failure for the next request."""

    def __init__(self) -> None:
        self.devboxes: dict[str, dict] = {}
        self.requests: list[dict] = []
        self.mode: str | None = None
        self.username = OWNER
        self.valid = True
        self.undeletable: set[str] = set()  # devboxes Lavas fails to delete
        # Harbor: repo (host/project/repository) -> {tag: digest}; digests
        # listed in ``untagged`` exist without tags; ``immutable`` tags are
        # flagged so by Harbor.
        self.registry: dict[str, dict[str, str]] = {}
        self.untagged: set[str] = set()
        self.immutable: set[str] = set()
        self.harbor_requests: list[str] = []
        # ImageBuild: ID -> item; ``build_result`` is the state a build reaches
        # on its second read (``RUNNING`` keeps it running).
        self.builds: dict[str, dict] = {}
        self.build_result = "SUCCEEDED"
        self.build_mode: str | None = None
        self.on_build_read = None  # called with the build item on every read
        # Private Harbor projects answer anonymous reads with 401.
        self.private: set[str] = set()
        # Lavas relabels and re-tags after its scan: the tag's final digest
        # differs from the one BuildKit pushed (wisehub, observed live).
        self.relabel = False
        # GetImageBuild stays ACCEPTED while the log already shows the push.
        self.lag = False
        self.push_log: str | None = "normal"  # None: no push line; "twice"
        self.requeue = False  # a cancelled build is re-run once (seen live)
        self.build_reads: list[str] = []  # failures of the next GetImageBuild calls
        self.log_status: int | None = None  # what GetLogs answers instead of a log
        self.log_extra: list[str] = []  # what the commands of a build print
        self.replace: dict[str, object] = {}  # action -> its Result, as it stands

    # -- Harbor ------------------------------------------------------------

    def tag(self, repo: str, tag: str, digest: str, immutable: bool = False) -> None:
        self.registry.setdefault(repo, {})[tag] = digest
        if immutable:
            self.immutable.add(f"{repo}:{tag}")

    def harbor(self, path: str):
        self.harbor_requests.append(path)
        parts = path.split("/")
        # /api/v2.0/projects/<p>/repositories/<r, encoded twice>/artifacts/<ref>
        project, repository = unquote(parts[4]), unquote(unquote(parts[6]))
        if project in self.private:
            return 401, {"errors": [{"code": "UNAUTHORIZED"}]}
        reference = unquote(parts[8])
        repo = f"harbor.will/{project}/{repository}"
        tags = self.registry.get(repo, {})
        if reference.startswith("sha256:"):
            digest = reference
            named = [t for t, d in tags.items() if d == digest]
            if not named and digest not in self.untagged:
                return 404, {"errors": [{"code": "NOT_FOUND"}]}
        else:
            if reference not in tags:
                return 404, {"errors": [{"code": "NOT_FOUND"}]}
            digest = tags[reference]
            named = [t for t, d in tags.items() if d == digest]
        return 200, {
            "digest": digest,
            "tags": [
                {"name": t, "immutable": f"{repo}:{t}" in self.immutable} for t in named
            ]
            or None,
        }

    @staticmethod
    def page(items: list, number, size) -> list:
        """One page of a list, as Lavas gives it: never more than 100 items."""
        size = min(int(size), 100)
        return items[(int(number) - 1) * size :][:size]

    # -- ImageBuild --------------------------------------------------------

    def image_build(self, action: str, body: dict):
        if action == "CreateImageBuild":
            spec = body["ImageBuild"]
            if self.build_mode == "reject":
                return 200, {"RetCode": 20001, "Msg": "INVALID_PARAMS"}
            if self.build_mode == "insufficient":  # observed on real Lavas
                message = (
                    "[rpc error: code = Unknown desc = insufficient target image, "
                    f"image:{spec['ImageNames'][0]},user:{OWNER}]"
                )
                return 200, {"RetCode": 20003, "Msg": message}
            build_id = "image-build-" + uuid.uuid4().hex[:8]
            self.builds[build_id] = {
                **spec,
                "Id": build_id,
                "Namespace": OWNER,
                "State": "IMAGE_BUILD_STATE_ACCEPTED",
                "reads": 0,
            }
            if self.build_mode == "drop":
                return None, None
            return self.ok({"ImageBuild": self.public(build_id)})
        if action == "ListImageBuilds":
            items = [
                self.public(i)
                for i, b in self.builds.items()
                if not body.get("Name") or b["Name"] == body["Name"]
            ]
            if not items:  # as observed on 2027-01-01
                return self.ok({"Message": "Success"})
            shown = self.page(items, body["Page"], body["PageSize"])
            return self.ok({"ImageBuilds": shown, "TotalSize": len(items)})
        if action == "GetImageBuild":
            build = self.builds.get(body["Id"])
            if build is None:
                return 200, {"RetCode": 20003, "Msg": NOT_FOUND}
            if self.build_reads:
                return int(self.build_reads.pop(0)), {"Message": "injected"}
            build["reads"] += 1
            if build.pop("requeue", False):
                build["State"] = "IMAGE_BUILD_STATE_PENDING"
            if build["Dockerfile"].endswith("RUN exit 1\n"):  # resolve probe
                if build["State"] == "IMAGE_BUILD_STATE_ACCEPTED":
                    build["State"] = "IMAGE_BUILD_STATE_RUNNING"
            elif self.lag:
                if build["reads"] >= 2 and "pushed" not in build:
                    self.push(build)
            elif build["State"] == "IMAGE_BUILD_STATE_ACCEPTED":
                build["State"] = "IMAGE_BUILD_STATE_RUNNING"
            elif build["State"] == "IMAGE_BUILD_STATE_RUNNING":
                if self.build_result != "RUNNING":
                    build["State"] = "IMAGE_BUILD_STATE_" + self.build_result
                    if self.build_result == "SUCCEEDED":
                        self.push(build)
            if self.on_build_read:
                self.on_build_read(build)
            return self.ok({"ImageBuild": self.public(body["Id"])})
        if action == "CancelImageBuild":
            build = self.builds[body["Id"]]
            build["State"] = "IMAGE_BUILD_STATE_CANCELLED"
            build["cancels"] = build.get("cancels", 0) + 1
            if self.requeue and build["cancels"] == 1:
                build["requeue"] = True  # Lavas re-runs it after the cancel
            return self.ok({"ImageBuild": self.public(body["Id"])})
        if action == "GetLogs" and self.log_status:
            return self.log_status, {"Message": "injected"}
        if action == "GetLogs":
            return self.ok({"Message": "ok", "Logs": self.logs(body["ResourceID"])})
        return None

    def push(self, build: dict) -> None:
        """BuildKit pushes the target; Lavas may re-tag a relabelled image."""
        target = build["ImageNames"][0]
        repo, tag = target.rsplit(":", 1)
        pushed = "sha256:" + hashlib.sha256(build["Dockerfile"].encode()).hexdigest()
        final = pushed
        if self.relabel:
            relabelled = ("relabelled" + build["Dockerfile"]).encode()
            final = "sha256:" + hashlib.sha256(relabelled).hexdigest()
        build["pushed"] = pushed
        self.tag(repo, tag, final)

    def logs(self, build_id: str) -> list[str]:
        build = self.builds[build_id]
        lines = ["#1 [internal] load build definition from Dockerfile"]
        lines += self.log_extra
        dockerfile = build["Dockerfile"]
        if dockerfile.endswith("RUN exit 1\n"):
            reference = dockerfile.split("\n", 1)[0].removeprefix("FROM ")
            repo, tag = reference.rsplit(":", 1)
            digest = self.registry.get(repo, {}).get(tag)
            if digest:
                lines.append(f"#2 resolve {reference}@{digest} 0.1s done")
            lines.append("ERROR: failed to solve: exit code: 1")
            return lines
        if "pushed" in build and self.push_log:
            target = build["ImageNames"][0]
            lines.append(
                f"#9 pushing manifest for {target}@{build['pushed']} 0.2s done"
            )
            if self.push_log == "twice":
                other = "sha256:" + "1" * 64
                lines.append(f"#9 pushing manifest for {target}@{other} 0.2s done")
            lines.append("Scanning supported plugins")
        return lines

    def public(self, build_id: str) -> dict:
        hidden = {"reads", "cancels", "requeue", "pushed"}
        return {k: v for k, v in self.builds[build_id].items() if k not in hidden}

    @staticmethod
    def ok(result):
        return 200, {"RetCode": 0, "Msg": "Success", "ReqUuid": "r1", "Result": result}

    # -- control plane -----------------------------------------------------

    def handle(self, method: str, path: str, body):
        self.requests.append({"method": method, "path": path, "body": body})
        if path == "/api_keys/verify":
            return 200, {"valid": self.valid, "username": self.username}
        action = (body or {}).get("Action")
        mode = self.mode
        if mode != "drop" or action == "CreateLLMDevBox":
            self.mode = None
        if mode and mode.startswith("status"):
            return int(mode.removeprefix("status")), {"Message": "injected"}
        if mode == "ret20001":
            return 200, {"RetCode": 20001, "Msg": "INVALID_PARAMS", "ReqUuid": "r2"}
        if mode == "ret20003":
            return 200, {"RetCode": 20003, "Msg": "CALL_BACKEND_FAILED"}
        if action in self.replace:
            return self.ok(self.replace[action])
        if action in (
            "CreateImageBuild",
            "ListImageBuilds",
            "GetImageBuild",
            "CancelImageBuild",
            "GetLogs",
        ):
            return self.image_build(action, body)
        if action == "CreateLLMDevBox":
            name = "llm-devbox-" + uuid.uuid4().hex[:8]
            created = datetime.now(UTC) + timedelta(milliseconds=len(self.devboxes))
            self.devboxes[name] = {
                **body["llm_devbox"],
                "Id": name,
                "Creator": self.username,
                "CreateTime": created.isoformat().replace("+00:00", "Z"),
                "State": "LLM_DEVBOX_STATE_PENDING",
                "Uris": {"Ssh": "ssh://root@10.0.0.9:31661"},
                "Secret": SECRET,
            }
            if mode == "drop":
                return None, None
            return self.ok({"LLMDevBox": self.devboxes[name]})
        if action == "ListLLMDevBoxs":
            key, _, value = json.loads(body["filter"])["Label"].partition("=")
            items = [
                {k: v for k, v in item.items() if k != "Secret"}
                for item in self.devboxes.values()
                if item["Labels"].get(key) == value
            ]
            states = ["ACCEPTED", "PENDING", "RUNNING", "CANCELLED"]
            if not items:  # as observed on 2027-01-01
                return self.ok({"States": states})
            shown = self.page(items, body["page"], body["pageSize"])
            return self.ok({"LLMDevBoxs": shown, "Total": len(items), "States": states})
        item = self.devboxes.get((body or {}).get("id") or "")
        if item is None:
            return 200, {"RetCode": 20003, "Msg": NOT_FOUND}
        if action == "GetLLMDevBox":
            return self.ok(item)
        if action == "CancelLLMDevBox":
            item["State"] = "LLM_DEVBOX_STATE_CANCELLED"
            return self.ok({})
        if action == "DeleteLLMDevBox":
            if item["State"] == "LLM_DEVBOX_STATE_DELETED":
                return 200, {"RetCode": 20003, "Msg": NOT_FOUND}
            if item["Id"] in self.undeletable:
                return 200, {"RetCode": 20003, "Msg": "CALL_BACKEND_FAILED"}
            item["State"] = "LLM_DEVBOX_STATE_DELETED"  # It stays in the list.
            return self.ok({})
        return 200, {"RetCode": 20001, "Msg": "unknown action"}

    def states(self) -> list[str]:
        return [
            item["State"].removeprefix("LLM_DEVBOX_STATE_")
            for item in self.devboxes.values()
        ]

    def actions(self) -> list[str]:
        """The dynamic actions asked for, in order."""
        return [r["body"]["Action"] for r in self.requests if r["path"] == "/dynamic"]


def _handler(fake: FakeLavas):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def _serve(self, body):
            parts = urlsplit(self.path)
            if parts.path.startswith("/api/v2.0/"):  # Harbor: anonymous
                status, payload = fake.harbor(parts.path)
                data = json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                return
            if body is None and parts.query:
                body = dict(parse_qsl(parts.query))
            if self.headers.get("X-API-Key") != KEY:
                self.send_response(401)
                self.end_headers()
                return
            path = urlsplit(self.path).path
            status, payload = fake.handle(self.command, path, body)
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
    thread = threading.Thread(
        target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
    )
    thread.start()
    monkeypatch.setenv(KEY_ENV, KEY)
    fake.config = {
        "api": f"{request.param}://localhost:{server.server_address[1]}",
        "api_key_env": KEY_ENV,
        "resource_group": "c9965-1t-base",
        "user_group": "molq-test",
        "owner": OWNER,
        "timeout_seconds": 5,
        "harbor": {
            "host": "harbor.will",
            "api": f"{request.param}://localhost:{server.server_address[1]}",
        },
    }
    if request.param == "https":
        fake.config["ca_file"] = str(cert)
    fake.pin = pin
    yield fake
    server.shutdown()
    server.server_close()
