"""A fake Lavas API (agent sandboxes, ImageBuild) and Harbor over real TLS.

The same server answers Harbor's anonymous artifact API below ``/api/v2.0/``.

The control plane keeps templates and sandboxes in memory. The sandbox
runtime (``<endpoint>/execute/stream/v2``, ``/upload``, ``/download/<name>``)
is semantic: it recognises molq-lavas' control scripts (probe, start, pack,
remove) and applies their effects to a per-sandbox directory that stands in
for the sandbox filesystem. The scripts themselves run for real in
``test_staging.py``. Fixtures do not prove real Lavas works.
"""

from __future__ import annotations

import base64
import hashlib
import io
import json
import shlex
import shutil
import ssl
import subprocess
import tarfile
import threading
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qsl, unquote, urlsplit

import pytest

KEY_ENV = "FAKE_LAVAS_TEST_KEY"
KEY = "test-key-not-a-secret"
OWNER = "tester"
NOT_FOUND = "[rpc error: code = NotFound desc = mongodb document not found]"


class FakeLavas:
    """In-memory Lavas; ``mode`` injects one failure for the next request."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.templates: dict[str, dict] = {}
        self.sandboxes: dict[str, dict] = {}
        self.fs: dict[str, Path] = {}
        self.requests: list[dict] = []
        self.mode: str | None = None
        self.username = OWNER
        # Applied when a job starts: (exit_code or None for "still running",
        # {relative path: content}, stdout text).
        self.outcome: tuple[int | None, dict[str, str], str] = (0, {}, "")
        self.visible: set[str] = set()  # host paths a sandbox can see
        self.undeletable: set[str] = set()  # sandbox IDs Delete ignores
        self.tamper: bytes | None = None  # replaces the next packed archive
        self.split_above: int | None = None
        self.started = 0
        self.uploads: list[tuple[str, str]] = []  # (sandbox ID, file name)
        self.fail_uploads_after: int | None = None  # then answer 503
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
            return self.ok({"ImageBuilds": items, "TotalSize": len(items)})
        if action == "GetImageBuild":
            build = self.builds.get(body["Id"])
            if build is None:
                return 200, {"RetCode": 20003, "Msg": NOT_FOUND}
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

    def sandbox_root(self, sandbox_id: str) -> Path:
        return self.fs[sandbox_id]

    def at(self, sandbox_id: str, path: str) -> Path:
        """Where a sandbox path lives in the stand-in filesystem."""
        return self.fs[sandbox_id] / path.lstrip("/")

    # -- control plane -----------------------------------------------------

    def handle(self, method: str, path: str, body):
        self.requests.append({"method": method, "path": path, "body": body})
        if path == "/api_keys/verify":
            return 200, {"valid": True, "username": self.username}
        if path.startswith("/sandbox/"):
            return self.runtime(method, path, body)
        action = (body or {}).get("Action")
        mode, self.mode = self.mode, None
        if mode and mode.startswith("status"):
            return int(mode.removeprefix("status")), {"Message": "injected"}
        if mode == "ret20001":
            return 200, {"RetCode": 20001, "Msg": "INVALID_PARAMS", "ReqUuid": "r2"}
        if mode == "ret20003":
            return 200, {"RetCode": 20003, "Msg": "CALL_BACKEND_FAILED"}
        if action in (
            "CreateImageBuild",
            "ListImageBuilds",
            "GetImageBuild",
            "CancelImageBuild",
            "GetLogs",
        ):
            return self.image_build(action, body)
        if action == "CreateSandboxTemplate":
            if body["Name"] in self.templates:
                return 200, {"RetCode": 20003, "Msg": "already exists"}
            self.templates[body["Name"]] = dict(body)
            return self.ok({"Id": "tpl-" + uuid.uuid4().hex[:6], "Name": body["Name"]})
        if action == "GetSandboxTemplate":
            found = self.templates.get(body["name"])
            return (
                self.ok(found) if found else (200, {"RetCode": 20003, "Msg": NOT_FOUND})
            )
        if action == "DeleteSandboxTemplate":
            if self.templates.pop(body["name"], None) is None:
                return 200, {"RetCode": 20003, "Msg": NOT_FOUND}
            return self.ok({})
        if action == "CreateAgentSandbox":
            template = self.templates.get(body["TemplateRef"])
            if template is None:
                return 200, {"RetCode": 20003, "Msg": NOT_FOUND}
            sandbox_id = "agent-sandbox-" + uuid.uuid4().hex[:10]
            self.fs[sandbox_id] = self.root / sandbox_id
            (self.fs[sandbox_id] / "app").mkdir(parents=True)
            item = {
                "Id": sandbox_id,
                "Namespace": OWNER,
                "TemplateRef": body["TemplateRef"],
                "Labels": dict(body["Labels"]),
                "Status": {
                    "State": "SANDBOX_STATE_PENDING",
                    "Endpoint": "",
                    "ShutdownTime": "2999-01-01T00:00:00Z",
                    "ResolvedSpec": {
                        **template["Spec"],
                        "Env": {
                            **template["Spec"]["Env"],
                            "AGENT_SANDBOX_WORKDIR": "/app",
                            "AGENT_SANDBOX_MAX_UPLOAD_BYTES": "33554432",
                            "AGENT_SANDBOX_MAX_DOWNLOAD_BYTES": "67108864",
                        },
                    },
                },
                "CreateTime": "2026-11-19T00:00:00Z",
            }
            self.sandboxes[sandbox_id] = item
            if mode == "drop":
                return None, None
            return self.ok(item)
        if action == "ListAgentSandboxes":
            # Observed on Lavas: a deleted sandbox disappears from listings.
            items = [
                i
                for i in self.sandboxes.values()
                if i["Status"]["State"] != "SANDBOX_STATE_DELETED"
            ]
            if body.get("id"):
                items = [i for i in items if i["Id"] == body["id"]]
            for key, value in (body.get("label_selector") or {}).items():
                items = [i for i in items if i["Labels"].get(key) == value]
            return self.ok({"Sandboxes": items, "TotalCount": len(items)})
        if action == "DeleteAgentSandbox":
            item = self.sandboxes.get(body["id"])
            if item is None:
                return 200, {"RetCode": 20003, "Msg": NOT_FOUND}
            if body["id"] not in self.undeletable:
                item["Status"].update(State="SANDBOX_STATE_DELETED", Endpoint="")
            return self.ok({})
        return 200, {"RetCode": 20001, "Msg": "unknown action"}

    def run(self, sandbox_id: str) -> None:
        """The sandbox becomes RUNNING with a runtime endpoint."""
        self.sandboxes[sandbox_id]["Status"].update(
            State="SANDBOX_STATE_RUNNING",
            Endpoint=f"/sandbox/fake/{OWNER}/{sandbox_id}/8888/",
        )

    def only(self) -> str:
        (sandbox_id,) = self.sandboxes
        return sandbox_id

    # -- sandbox runtime ----------------------------------------------------

    def runtime(self, method: str, path: str, body):
        parts = path.split("/")
        sandbox_id, rest = parts[4], "/".join(parts[6:])
        item = self.sandboxes.get(sandbox_id)
        if item is None or item["Status"]["State"] != "SANDBOX_STATE_RUNNING":
            return 503, {"Message": "sandbox not running"}
        app = self.fs[sandbox_id] / "app"
        if rest == "upload":
            name, data = body
            if self.fail_uploads_after is not None:
                if self.fail_uploads_after == 0:
                    return 503, {"Message": "gateway"}
                self.fail_uploads_after -= 1
            self.uploads.append((sandbox_id, name))
            (app / name).write_bytes(data)
            return 200, {"ok": True}
        if rest.startswith("download/"):
            name = unquote(rest.removeprefix("download/"))
            target = app / name
            if not target.is_file():
                return 404, {"Message": "missing"}
            return 200, target.read_bytes()
        if rest == "execute/stream/v2":
            _, _, script = shlex.split(body["command"])
            code, out = self.execute(sandbox_id, script)
            return 200, _events(out, code)
        return 404, {"Message": "unknown runtime path"}

    def execute(self, sandbox_id: str, script: str) -> tuple[int, str]:
        root = self.fs[sandbox_id]
        if "already-started" in script:
            return 0, self.start(sandbox_id, script)
        if "molq-state new" in script:
            return 0, self.probe(sandbox_id, script)
        if "molq-state listed" in script:
            rows = [
                f"molq-piece {p.stat().st_size} {p.name}\n"
                for p in (root / "app").glob(".molq-pack-*")
            ]
            return 0, "".join(rows) + "molq-state listed\n"
        if "molq-archive" in script:
            return self.pack(sandbox_id, script)
        if script.startswith('wd="${AGENT_SANDBOX_WORKDIR:-/app}"; rm -f'):
            for name in shlex.split(script.split("rm -f --", 1)[1]):
                (root / "app" / name.removeprefix("$wd/")).unlink(missing_ok=True)
            return 0, ""
        return 127, "unknown script"

    @staticmethod
    def _ctl(script: str) -> str:
        return script.split("/var/tmp/molq-lavas/", 1)[1].split()[0].strip("'")

    def start(self, sandbox_id: str, script: str) -> str:
        ctl = self.at(sandbox_id, "/var/tmp/molq-lavas/" + self._ctl(script))
        uploads = [
            w.removeprefix("$wd/")
            for w in shlex.split(script.split("rm -f --", 1)[1].split(";")[0])
        ]
        app = self.fs[sandbox_id] / "app"
        if ctl.exists():
            for name in uploads:
                (app / name).unlink(missing_ok=True)
            return "molq-state already-started\n"
        ctl.mkdir(parents=True)
        guards = shlex.split(script.split("for p in ", 1)[1].split("; do", 1)[0])
        if any(g in self.visible for g in guards):
            reason = "host shared storage is visible in the sandbox: " + guards[0]
            (ctl / "guard_failed").write_text(reason)
            return "molq-state guard\n"
        data = b"".join((app / name).read_bytes() for name in uploads)
        for name in uploads:
            (app / name).unlink()
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as tar:
            tar.extractall(self.fs[sandbox_id], filter="data")
        for line in (ctl / "prepare.sh").read_text().splitlines():
            if line.startswith("unpack "):
                root, *names = shlex.split(line.removesuffix(" &"))[1:]
                data = b"".join((app / name).read_bytes() for name in names)
                for name in names:
                    (app / name).unlink()
                self.at(sandbox_id, root).mkdir(parents=True, exist_ok=True)
                with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as tar:
                    tar.extractall(self.at(sandbox_id, root), filter="data")
        (ctl / "launched").write_text("0")
        self.started += 1
        self.apply(sandbox_id, ctl)
        return "molq-state started\n"

    def apply(self, sandbox_id: str, ctl: Path) -> None:
        """Run the job: write its files and stdout, then its exit code."""
        code, files, stdout = self.outcome
        (ctl / "pid").write_text("1")
        run = self.run_dir(sandbox_id, ctl)
        for relative, content in files.items():
            target = run / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content)
        with (run / "stdout").open("a") as handle:
            handle.write(stdout)
        (run / "stderr").touch()
        if code is not None:
            (ctl / "exit_code").write_text(f"{code}\n")

    def run_dir(self, sandbox_id: str, ctl: Path) -> Path:
        script = (ctl / "run.sh").read_text()
        stdout = script.split(" >>", 1)[1].split(" 2>>", 1)[0]
        path = shlex.split(stdout)[0]
        return self.at(sandbox_id, path).parent

    def finish_job(self, sandbox_id: str, code: int, timed_out: bool = False) -> None:
        ctl = next((self.fs[sandbox_id] / "var/tmp/molq-lavas").iterdir())
        if timed_out:
            (ctl / "timed_out").touch()
        (ctl / "exit_code").write_text(f"{code}\n")

    def probe(self, sandbox_id: str, script: str) -> str:
        ctl = self.at(sandbox_id, "/var/tmp/molq-lavas/" + self._ctl(script))
        if not ctl.is_dir():
            return "molq-state new\n"
        if (ctl / "guard_failed").exists():
            reason = (ctl / "guard_failed").read_text()
            return f"molq-state guard {reason}\n"
        if (ctl / "exit_code").exists():
            timeout = " timeout" if (ctl / "timed_out").exists() else ""
            return (
                f"molq-state exit {(ctl / 'exit_code').read_text().strip()}{timeout}\n"
            )
        if (ctl / "pid").read_text() == "lost":
            return "molq-state lost\n"
        return "molq-state running\n"

    def pack(self, sandbox_id: str, script: str) -> tuple[int, str]:
        directory = shlex.split(script.split(" -C ", 1)[1].split(" .", 1)[0])[0]
        name = shlex.split(script.split("tar -czf ", 1)[1].split()[0])[0]
        name = name.removeprefix("$wd/")
        app = self.fs[sandbox_id] / "app"
        buffer = io.BytesIO()
        with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
            tar.add(self.at(sandbox_id, directory), arcname=".")
        data = self.tamper if self.tamper is not None else buffer.getvalue()
        self.tamper = None
        digest = hashlib.sha256(data).hexdigest()
        limit = self.split_above or int(script.split("-gt ", 1)[1].split(" ]", 1)[0])
        if len(data) > limit:
            chunk = int(script.split("split -b ", 1)[1].split()[0])
            for index in range(0, len(data), chunk):
                (app / f"{name}.part{index // chunk:06d}").write_bytes(
                    data[index : index + chunk]
                )
        else:
            (app / name).write_bytes(data)
        return 0, f"molq-archive {digest} {len(data)}\n"


def _events(stdout: str, code: int) -> bytes:
    lines = []
    if stdout:
        encoded = base64.b64encode(stdout.encode()).decode()
        lines.append({"type": "stdout", "data_base64": encoded})
    lines.append({"type": "exit", "exit_code": code})
    return b"".join(json.dumps(line).encode() + b"\n" for line in lines)


def _multipart(content_type: str, raw: bytes) -> tuple[str, bytes]:
    boundary = content_type.split("boundary=", 1)[1].encode()
    part = raw.split(b"--" + boundary)[1]
    head, _, rest = part.partition(b"\r\n\r\n")
    name = head.split(b'filename="', 1)[1].split(b'"', 1)[0].decode()
    return name, rest[: -len(b"\r\n")]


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
            if isinstance(payload, bytes):
                data, kind = payload, "application/octet-stream"
            else:
                data, kind = json.dumps(payload).encode(), "application/json"
            self.send_response(status)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(len(data)))
            if path.endswith("/execute/stream/v2"):
                self.send_header("X-Lavas-Execute-Protocol", "2")
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            self._serve(None)

        def do_POST(self):
            length = int(self.headers.get("Content-Length", 0))
            raw = self.rfile.read(length)
            kind = self.headers.get("Content-Type", "")
            if kind.startswith("multipart/form-data"):
                self._serve(_multipart(kind, raw))
            else:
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
def lavas(request, certificate, monkeypatch, tmp_path):
    cert, key, pin = certificate
    fake = FakeLavas(tmp_path / "sandboxes")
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
    monkeypatch.setattr("tempfile.tempdir", str(tmp_path / "tmp"))
    monkeypatch.setenv("TMPDIR", str(tmp_path / "tmp"))  # plugin child processes
    (tmp_path / "tmp").mkdir()
    shared = tmp_path / "shared"
    shared.mkdir()
    fake.shared = str(shared)
    fake.config = {
        "api": f"{request.param}://localhost:{server.server_address[1]}",
        "api_key_env": KEY_ENV,
        "resource_group": "c9965-1t-base",
        "user_group": "molq-test",
        "owner": OWNER,
        "shared_roots": [str(shared)],
        "exclude_mount_paths": [str(tmp_path), "/scratch"],
        "timeout_seconds": 5,
        "input_cache": str(tmp_path / "input-cache"),
        "harbor": {
            "host": "harbor.will",
            "api": f"{request.param}://localhost:{server.server_address[1]}",
        },
        "image_tags": {
            f"harbor.will/wise/compute@sha256:{c * 64}": f"harbor.will/wise/compute:ck-{c}"
            for c in "cd"
        },
    }
    if request.param == "https":
        fake.config["ca_file"] = str(cert)
    fake.scheme = request.param
    for c in "cd":
        fake.tag("harbor.will/wise/compute", f"ck-{c}", "sha256:" + c * 64)
    fake.pin = pin
    yield fake
    server.shutdown()
    server.server_close()
    shutil.rmtree(fake.root, ignore_errors=True)
