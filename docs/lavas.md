# Lavas

`molq.lavas` does two things: it opens and closes a Lavas devbox as the machine
of a cluster, and it builds images with Lavas ImageBuild. Submitting, waiting,
cancelling, logs and files are molq's own, as on any other machine it reaches
over SSH. It talks raw HTTP and does not need the `lavas` SDK.

## One devbox, many jobs

```json
{
  "name": "gpu-box",
  "scheduler": "shell",
  "capacity": {"cpus": 16, "memory_bytes": "128000000000", "gpus": 1},
  "lifecycle": {
    "command": ["/opt/venv/bin/python", "-m", "molq.lavas.devbox"],
    "idle_seconds": 1800,
    "config": {
      "api_key_env": "LAVAS_API_KEY",
      "owner": "me",
      "resource_group": "g5090-base",
      "user_group": "my-group",
      "machine_type": ["G5090"],
      "image": "harbor.will/personal-me/devbox:1"
    }
  }
}
```

```sh
molq cluster register --definition @gpu-box.json
molq job submit gpu-box --project-root /shared/project -- python train.py
```

The first job opens the devbox, the next ones run on it, and it is closed after
half an hour without a job. [Open and close the machine](schedulers.md#open-and-close-the-machine)
says how molq decides that. The devbox is exactly as large as `capacity`.

| Call | What it does |
|---|---|
| `open` | Checks that the API key belongs to `owner`. Creates a devbox labelled `molq-cluster=<cluster ID>`, unless a live one has that label |
| `status` | `opening` until Lavas reports `RUNNING`, then `open`; molq itself waits until the devbox answers. `closed` when no live devbox has the label; an unknown Lavas state is never taken for closed |
| `close` | Checks the owner, cancels the devbox and deletes it |

The image needs an SSH server, `bash`, `ps`, `flock`, `taskset` and `lscpu`, and
`rsync` for transfers. If the
shared storage is mounted (`storage_types`), a project has the same path there
as here and nothing has to be copied.

Lavas gives each devbox a login password. It is used once, to add the public key
of `identity_file` to `~/.ssh/authorized_keys` of the devbox; it is never
stored, printed or put on a command line. A key registered with your Lavas
account works without that step: name it as `identity_file`.

## Configuration

`lifecycle.config`:

| Key | Meaning |
|---|---|
| `api_key_env` | Variable holding the API key, set where `molq serve` runs (required) |
| `owner` | Lavas account of that key (required). Nothing is opened or closed under another one |
| `resource_group`, `user_group` | Machine pool and account (required) |
| `image` | Image of the devbox, `repo:tag` |
| `machine_type` | Machine types to choose from |
| `storage_types` | Shared storage to mount, default `["all-flash"]` |
| `exclude_mount_paths` | Shared mounts to leave out; exact mount paths |
| `identity_file` | Private SSH key, its `.pub` beside it. Default `~/.ssh/molq-lavas`, made on first use |
| `priority`, `preemption_class` | Default 5 and `normal` (or `protected`, `critical`) |
| `api` | Base URL, default `http://api.lavas.will` |
| `timeout_seconds` | One HTTP request, default 30 |
| `insecure_skip_verify`, `ca_file`, `pin_sha256` | TLS for `https://` URLs |
| `harbor.host` | Internal Harbor host, default `harbor.will` |
| `harbor.aliases` | Other names of it, default `["harbor.will.wq"]` |
| `harbor.api` | Harbor API base URL, default `https://<host>` |
| `harbor.mirror_project` | willmat's mirror project; required with `image_build.mirrors` |
| `image_build` | Preparer settings; absent, the cluster builds no images |
| `image_build.repository_prefix` | Required, e.g. `personal-<user>/molq`: a project the Lavas account may push to |
| `image_build.receipts` | Receipt root, default `$XDG_STATE_HOME/molq-lavas/image-builds` (`~/.local/state/...`) |
| `image_build.resource_groups` | Build machine resource groups, default `[resource_group]` |
| `image_build.cpu`, `image_build.memory_gib` | Build machine, default 4 / 16 (willmat `build_cpu`, `build_memory_gib`) |
| `image_build.timeout_seconds` | Longest wait for a build, default 86400 |
| `image_build.poll_seconds` | Interval between state reads, default 30 |
| `image_build.mirrors` | Optional willmat `images/mirrors.json` |
| `image_build.digest_from_build_log` | The target project is private; see [Private target project](#private-target-project). Default false |
| `image_build.resolve_timeout_seconds` | Longest wait for a resolve probe, default 900 |

## Image preparation (`lavas` preparer)

The preparer follows willmat-pipeline `images/build.py` (with
`images/lavas_api.py`, `images/mirrors.py` and `scheduler/deployment.py`). It
is client-side Python and never enters serve.

```python
import os
from molq.image import ImageRequest, plan_image, prepare_image

os.environ["LAVAS_CLUSTER_FILE"] = "/path/to/lavas-cluster.json"
request = ImageRequest(
    profile={"context": "/abs/path/to/context", "family": "smoke"},
    target="lavas",
)
plan = plan_image(request, "lavas")      # reads Harbor only; builds nothing
image = prepare_image(request, "lavas")  # repo@sha256:<digest> pushed to Harbor
```

### Request

| `ImageRequest` field | Meaning |
|---|---|
| `profile.context` | Absolute build-context directory with a `Dockerfile` (required) |
| `profile.family` | Image family, `[a-z0-9][a-z0-9-]{0,48}` (required). No other profile keys are accepted |
| `platform` | Must be `linux/amd64` |
| `target` | Optional; when set it must equal the cluster definition's `name` |
| `lock` | Optional `details` of an earlier `PreparedImage`. With the same target and context digest, and Harbor still mapping the target tag to the locked digest, it is returned without contacting Lavas. Another target/context is `INVALID_INPUT`; a moved tag is `IMAGE_TARGET_CHANGED` |

The preparer reads the cluster definition named by `$LAVAS_CLUSTER_FILE` (or
passed as `LavasImagePreparer(cluster_file)`); its `lifecycle.config` must have
an `image_build` section. A devbox names the built image by its tag,
`details["target"]`.

### Rules (willmat `images/build.py`)

| willmat | molq `lavas` preparer |
|---|---|
| `prepare`: ordinary unlinked files only; no `private`, `.git`, `.env`, `auth.json`, `credentials.json`; `Dockerfile` required | Same (`INVALID_INPUT`) |
| `prepare`: every external `FROM` matches `.+@sha256:<64 hex>` (stage aliases allowed) | Same; refused with `all external FROM images must be digest pinned` |
| Context identity: SHA-256 of the sorted `{path: sha256}` JSON | Same (`context_sha256`) |
| Target `<harbor>/<prefix>-<family>:pipeline-<digest[:16]>`, prefix `[a-z0-9][a-z0-9-]*(/[a-z0-9][a-z0-9-]*)+` | Same, prefix `image_build.repository_prefix` |
| Build key: the context digest for willmat's legacy project, else SHA-256 of the target; name `wm-image-<family[:24]>-<key[:16]>` | Always SHA-256 of the target (molq has no legacy project); same name, so a molq build and a willmat build of the same target are the same ImageBuild |
| `registry`: aliases rewritten, other registries refused, anonymous Harbor API without TLS verification | Same; TLS per `insecure_skip_verify`/`ca_file` |
| `resolve_build_base`: verified mirror replaces the base (`preferred_entry`); tags from the mirror record, else Harbor by digest (digest must match); `sorted(tags, key=(tag == "latest", tag))[0]`; the tag is re-read and must be the pinned digest | Same (mirror map `image_build.mirrors`, verified with willmat's `load` rules). willmat's `images/catalog.json` tag hints are not used; Harbor's tag list is. The transport reference uses the canonical host. A moved tag is `IMAGE_BASE_CHANGED`; a base outside Harbor or without tags is `INVALID_INPUT` |
| `render_backend_dockerfile`: `FROM` and `--from=` pinned references become transport tags | Same; the rendered file is `Dockerfile.lavas` in the receipt directory |
| Lavas receives only the Dockerfile text | Local `COPY`/`ADD` sources are refused (`--from=`, heredocs and remote `ADD` URLs are allowed) |
| `require_lavas_owner` before any build call | `POST /api_keys/verify`; another username is `PERMISSION_DENIED` |
| Receipt under a per-build-key `flock`; a receipt without an ID is reconciled by exact name + target, ambiguity refuses; a `rejected_before_create` receipt is moved aside | Same, in `<receipts>/<family>/<build key>/receipt.json` with lock `<build key>.lock` |
| No receipt: an existing target in Harbor is refused; an ImageBuild with the same name and target is reused; otherwise the context is re-hashed and must be unchanged before create | Same, except that an existing ImageBuild is looked up before the Harbor target, so a target pushed by that build is adopted rather than refused |
| Poll `GetImageBuild` to `SUCCEEDED`/`FAILED`/`CANCELLED`/`DELETED`; on expiry cancel the build it created | Same (`image_build.timeout_seconds`, `poll_seconds`); expiry is `IMAGE_BUILD_TIMEOUT` |
| After success: logs saved, `check_build_bases`, target digest from Harbor, `image = repo@digest`, `catalog_entry` | Same; `logs.json`, `receipt.json`; returns `PreparedImage` |

`plan` resolves the target, the context digest, every base and the build
resources, and reports the target's current Harbor digest and any receipt; it
sends nothing to Lavas and writes nothing.

`prepare` returns `PreparedImage(reference="<harbor>/<prefix>-<family>@sha256:<digest>")`
with `details`: `image`, `target`, `tag` (`pipeline-*`), `build_id`, `name`,
`build_key`, `context_sha256`, `rendered_dockerfile_sha256`, `base_images`
(`requested`, `transport`, `digest`, and mirror provenance), `state`,
`reused_build` and `receipt`. The receipt directory also holds `plan.json`,
`spec.json` (the exact `CreateImageBuild` body) and `Dockerfile.lavas`.

A build that ended `FAILED`/`CANCELLED`/`DELETED` is `IMAGE_BUILD_FAILED`, and
repeating the same context reports the same build again (as in willmat):
change the context to build anew. Other errors: `IMAGE_BUILD_REJECTED` (Lavas
refused the create: RetCode 1xxxx/20001, HTTP 400/401/403/422, or willmat's
backend-validation messages `insufficient target image` and `invalid docker
image in FROM instruction`; when the exact name and target are absent the
next call retries), `OUTCOME_UNKNOWN` (create sent without
a trustworthy answer; the next call reconciles by name),
`IMAGE_BACKEND_UNAVAILABLE` (Lavas or Harbor unreachable on a read).

### Private target project

A Lavas account may only push to projects it owns; on this deployment that is
`personal-<user>`, which can be private (anonymous Harbor reads answer 401).
With `image_build.digest_from_build_log: true` (wisehub's `[harbor]
digest_from_build_log` convention) the preparer then deviates from willmat,
which reads the target from Harbor:

| willmat (target read from Harbor) | molq with a private target |
|---|---|
| An existing target tag without a receipt is refused | Harbor cannot say; existence and reuse are decided by ImageBuild records (exact name and target) and the receipts. The receipt records `target_check` |
| Outcome from `GetImageBuild` | Also from the build log: the target's `pushing manifest for <target>@sha256:… done` line followed by `Scanning supported plugins` is success, `failed to solve` / `did not complete successfully: exit code` is failure (`state_source: build log`). Lavas was observed keeping `ACCEPTED` long after the push. |
| Digest of the target from Harbor | The build log must name exactly one pushed digest for the exact target (`pushed_digest`), else `IMAGE_DIGEST_UNVERIFIED`. Because Lavas may re-tag a relabelled image after its scan, the digest the tag finally names is read by a **resolve probe**: an ImageBuild `molq-resolve-<stamp>` with `FROM <target>` and `RUN exit 1`, whose log shows `resolve <target>@sha256:… done`; the probe pushes nothing and is cancelled at once, again whenever it leaves a terminal state (Lavas re-runs failed builds; a cancelled probe was observed going back to `PENDING`). The returned reference uses the probe's digest; `digest_source` records both |
| Approved image checked against Harbor on reuse | The receipt is the evidence (`target_check: receipt` for a `lock`) |

Base images stay in public projects and are still read and re-checked
anonymously. Without `digest_from_build_log`, a 401/403 on the target is
`IMAGE_BACKEND_UNAVAILABLE` and nothing is created.

### Resolving a tag (`resolve`)

`resolve_image(reference, "lavas", target)` returns the digest a Harbor tag
names now, building and pushing nothing. A reference already pinned by digest
is returned unchanged. A public tag is read from Harbor anonymously. When
Harbor answers 401/403 (a private project) and `digest_from_build_log` is set,
the tag is read with the user's own Lavas account by the same resolve probe
as above (an ImageBuild `FROM <tag>` / `RUN exit 1`, cancelled at once; the
owner is verified first). `details.source` says which: `harbor`,
`lavas resolve probe (Harbor read denied)` or `already pinned`. A missing tag
is `INVALID_INPUT`; a probe naming no single digest is `IMAGE_DIGEST_UNVERIFIED`.

### Command line (`molq-image`)

The image hook is client-side Python; `molq-image` exposes it to callers in
other languages, each call printing one JSON object (`{"result": ...}` or
`{"error": <ErrorData>}`) and exiting 0 or 1:

```bash
LAVAS_CLUSTER_FILE=/path/to/cluster.json LAVAS_API_KEY=... \
  molq-image prepare --preparer lavas --target lavas \
    --profile '{"context": "/abs/context", "family": "smoke"}'
molq-image resolve --preparer lavas --reference harbor.will/personal-me/molq-x:pipeline-0123456789abcdef
molq-image plan --preparer lavas --profile @profile.json
molq-image list
```

### ImageBuild wire shapes

- `CreateImageBuild`: `{"Action", "ImageBuild": {"Resources": {"Cpu",
  "Memory", "Gpu": 0, "ResourceGroups", "MachineType": []}, "Dockerfile":
  <text>, "Name", "ImageNames": [target], "Comment", "Labels"}}` →
  `{"ImageBuild": {"Id", "Name", "State", "ImageNames", "Namespace", ...}}`.
- `ListImageBuilds`: `{"Action", "Page": 1, "PageSize": 100, "Sort": null,
  "Name"}` → `{"ImageBuilds", "TotalSize"}`.
- `GET /dynamic?Action=GetImageBuild&Id=...`; `CancelImageBuild {"Id"}`;
  `GET /dynamic?Action=GetLogs&ResourceID=...&ResourceType=image-build&ResourceNamespace=...`.
- `State` is `IMAGE_BUILD_STATE_<ACCEPTED|PENDING|RUNNING|SUCCEEDED|FAILED|CANCELLED|DELETED>`.

## Limits

- Lavas refuses a target project the account cannot push to with
  `insufficient target image`. For a private target project the image digest
  is Lavas' resolve answer and the build log, not a Harbor read; Harbor
  credentials are not supported.
- The build-log line formats are those observed by wisehub; a Lavas change
  in them makes a private build `IMAGE_DIGEST_UNVERIFIED` rather than wrong.
- Lavas has no time limit for a devbox: only `molq serve` closes it.
