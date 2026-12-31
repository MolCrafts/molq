# Lavas

`molq.lavas` holds two [programs](programs.md): one opens and closes Lavas
devboxes as the machines of a cluster, the other builds images with ImageBuild. Submitting, waiting,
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
| `open` | Checks the SSH key files and that the API key belongs to `owner`. Creates a devbox labelled `molq-cluster=<machine ID>`, unless a live one has that label |
| `status` | `opening` until Lavas reports `RUNNING`, then `open`. A devbox that refuses the key gets it now. molq logs in itself, and gives up on one that refuses or does not answer for ten minutes. `closed` when no live devbox has the label, after a check that the key belongs to `owner`. An unknown Lavas state is never taken for closed, nor is a list that is not whole: all its pages are read |
| `close` | Checks the owner, then cancels and deletes every devbox with the label. If one fails, the others are still deleted, and molq calls again |

When the answer to a creation is lost, two devboxes can have the label. The oldest
is the machine, and `status` deletes the others.

Lavas refusing the key (RetCode 1xxxx, HTTP 401/403) is `AUTH_REQUIRED`, and refusing
the request (RetCode 20001, HTTP 400/422) is `INVALID_INPUT`; both end the jobs that
wait for the machine. After any other failure molq tries again.

The image needs an SSH server, `bash`, `ps`, `flock`, `taskset` and `lscpu`, and
`rsync` for transfers. If the
shared storage is mounted (`storage_types`), a project has the same path there
as here and nothing has to be copied.

### A job with its own image

A job that names a [`container.image`](jobs.md#an-image-of-its-own) gets a devbox
of its own with that image. It must be on the configured Harbor. Lavas pulls
`repo:tag` and takes no digest, so an image with a digest is opened only by a tag
that names exactly this digest now: the tag you give, or one that Harbor lists
for it. A private project does not show its digests; there, name the
`pipeline-...` tag with the digest, as `molq image build` returns it. molq cannot
check that digest: Lavas pulls whatever the tag names. Such a tag is made from the
content of the build context, so nothing that follows this rule moves it, but whoever
may push to the project can.

To keep a job away from the shared storage, use a cluster with
`"storage_types": []`: its devboxes have only what `mounts` brings.

Lavas gives each devbox a login password. It is used only while
the devbox refuses the key, to add the public key of `identity_file` once to
`~/.ssh/authorized_keys` there; it is never
stored, printed or put on a command line. A key registered with your Lavas
account works without that step: name it as `identity_file`.

## Configuration

`lifecycle.config`, and `image.config` with the same keys:

| Key | Meaning |
|---|---|
| `api_key_env` | Variable holding the API key, set where `molq serve` runs (required) |
| `owner` | Lavas account of that key (required). Nothing is opened or closed under another one |
| `resource_group` | Machine pool (required) |
| `user_group` | Account of the devbox; required there, and not used for images |
| `image` | Image of the devbox, `repo:tag` |
| `machine_type` | Machine types to choose from |
| `storage_types` | Shared storage to mount, default `["all-flash"]` |
| `exclude_mount_paths` | Shared mounts to leave out; exact mount paths |
| `identity_file` | Private SSH key, its `.pub` beside it; `open` refuses to start without both. Default `~/.ssh/molq-lavas`, made on first use |
| `priority`, `preemption_class` | Default 5 and `normal` (or `protected`, `critical`) |
| `api` | Base URL, default `http://api.lavas.will` |
| `timeout_seconds` | One HTTP request from connecting to the end of its answer, default 30, at most 60 |
| `insecure_skip_verify`, `ca_file` | TLS for `https://` URLs, the API and Harbor |
| `pin_sha256`, `harbor.pin_sha256` | SHA-256 of the certificate of the API and of Harbor, instead of a chain |
| `harbor.host` | Internal Harbor host, default `harbor.will` |
| `harbor.aliases` | Other names of it, default `["harbor.will.wq"]` |
| `harbor.api` | Harbor API base URL, default `https://<host>` |
| `harbor.mirror_project` | willmat's mirror project; required with `image_build.mirrors` |
| `image_build` | Only read by the image program, which needs it |
| `image_build.repository_prefix` | Required, e.g. `personal-<user>/molq`: a project the Lavas account may push to |
| `image_build.receipts` | Receipt root, default `$XDG_STATE_HOME/molq-lavas/image-builds` (`~/.local/state/...`) |
| `image_build.resource_groups` | Build machine resource groups, default `[resource_group]` |
| `image_build.cpu`, `image_build.memory_gib` | Build machine, default 4 / 16 (willmat `build_cpu`, `build_memory_gib`) |
| `image_build.timeout_seconds` | Longest wait for a build, default 86400 |
| `image_build.poll_seconds` | Interval between state reads, default 30 |
| `image_build.mirrors` | Optional willmat `images/mirrors.json`; a file that cannot be read is an error |
| `image_build.digest_from_build_log` | The target project is private; see [Private target project](#private-target-project). Default false |
| `image_build.resolve_timeout_seconds` | Longest wait for a resolve probe, default 900 |

## Images

The image program follows willmat-pipeline `images/build.py` (with
`images/lavas_api.py`, `images/mirrors.py` and `scheduler/deployment.py`). Name it
in the cluster definition:

```json
"image": {
  "command": ["/opt/venv/bin/python", "-m", "molq.lavas.image"],
  "config": {
    "api_key_env": "LAVAS_API_KEY", "owner": "me",
    "resource_group": "g5090-base",
    "image_build": {"repository_prefix": "personal-me/molq"}
  }
}
```

```sh
molq image plan gpu-box --profile '{"context": "/abs/context", "family": "smoke"}'
molq image build gpu-box --profile @profile.json
```

### Request

| Field | Meaning |
|---|---|
| `profile.context` | Absolute build-context directory with a `Dockerfile` (required) |
| `profile.family` | Image family, `[a-z0-9][a-z0-9-]{0,48}` (required). No other profile keys are accepted |
| `lock` | Optional `details` of an earlier image. With the same target and context digest, and Harbor still mapping the target tag to the locked digest, it is returned without contacting Lavas. Another target or context is `INVALID_INPUT`; a moved tag is `IMAGE_TARGET_CHANGED` |

### Rules (willmat `images/build.py`)

| willmat | `molq.lavas.image` |
|---|---|
| `prepare`: ordinary unlinked files only; no `private`, `.git`, `.env`, `auth.json`, `credentials.json`; `Dockerfile` required | Same (`INVALID_INPUT`) |
| `prepare`: every external `FROM` matches `.+@sha256:<64 hex>` (stage aliases allowed) | Same, read as BuildKit reads the file, and also for `COPY --from=`, `RUN --mount=...,from=` and `ONBUILD`; names of earlier stages, and for `COPY` their numbers, are allowed. Refused with `all external FROM images must be digest pinned`. An `# escape=` directive and quoted flags are refused. A `syntax` directive (`# syntax=`, `//syntax=`, also after `#!`) names an image that BuildKit runs: it must be pinned like a base, and is one of the `base_images` |
| Context identity: SHA-256 of the sorted `{path: sha256}` JSON | Same (`context_sha256`) |
| Target `<harbor>/<prefix>-<family>:pipeline-<digest[:16]>`, prefix `[a-z0-9][a-z0-9-]*(/[a-z0-9][a-z0-9-]*)+` | Same, prefix `image_build.repository_prefix` |
| Build key: the context digest for willmat's legacy project, else SHA-256 of the target; name `wm-image-<family[:24]>-<key[:16]>` | Always SHA-256 of the target (molq has no legacy project); same name, so a molq build and a willmat build of the same target are the same ImageBuild |
| `registry`: aliases rewritten, other registries refused, anonymous Harbor API without TLS verification | Same; TLS per `insecure_skip_verify`/`ca_file` |
| `resolve_build_base`: verified mirror replaces the base (`preferred_entry`); tags from the mirror record, else Harbor by digest (digest must match); `sorted(tags, key=(tag == "latest", tag))[0]`; the tag is re-read and must be the pinned digest | Same (mirror map `image_build.mirrors`, verified with willmat's `load` rules). willmat's `images/catalog.json` tag hints are not used; Harbor's tag list is. The transport reference uses the canonical host. A moved tag is `IMAGE_BASE_CHANGED`; a base outside Harbor or without tags is `INVALID_INPUT` |
| `render_backend_dockerfile`: `FROM` and `--from=` pinned references become transport tags | Same, for exactly the images that were checked; the rendered file is `Dockerfile.lavas` in the receipt directory |
| Lavas receives only the Dockerfile text | Local `COPY`/`ADD` sources are refused, also in the JSON form (`--from=`, heredocs and remote `ADD` URLs are allowed), and so is a bind mount of `RUN` without `from=` |
| `require_lavas_owner` before any build call | `POST /api_keys/verify`; another username, or a key that is not `valid`, is `PERMISSION_DENIED` |
| Receipt under a per-build-key `flock`; a receipt without an ID is reconciled by exact name + target, ambiguity refuses; a `rejected_before_create` receipt is moved aside | Same, in `<receipts>/<family>/<build key>/receipt.json` with lock `<build key>.lock`, which is held until the build ends: another call for the same image waits, at most `image_build.timeout_seconds`, then fails with `STATE_BUSY` |
| No receipt: an existing target in Harbor is refused; an ImageBuild with the same name and target is reused; otherwise the context is re-hashed and must be unchanged before create | Same, except that an existing ImageBuild is looked up before the Harbor target, so a target pushed by that build is adopted rather than refused |
| Poll `GetImageBuild` to `SUCCEEDED`/`FAILED`/`CANCELLED`/`DELETED`; on expiry cancel the build it created | Same (`image_build.timeout_seconds`, `poll_seconds`); expiry is `IMAGE_BUILD_TIMEOUT`, with `last_error` if the last read failed. The next call builds anew once the cancelled build has ended, and keeps its receipt as `receipt.cancelled-<time>.json`. A read that Lavas refuses ends the wait at once |
| After success: logs saved, `check_build_bases`, target digest from Harbor, `image = repo@digest`, `catalog_entry` | Same; `logs.json`, `receipt.json`; returns `PreparedImage` |

`plan` resolves the target, the context digest, every base and the build
resources, and reports the target's current Harbor digest and any receipt; it
sends nothing to Lavas and writes nothing.

`build` returns `<harbor>/<prefix>-<family>:pipeline-<context>@sha256:<digest>`
with `details`: `image`, `target`, `tag` (`pipeline-*`), `build_id`, `name`,
`build_key`, `context_sha256`, `rendered_dockerfile_sha256`, `base_images`
(`requested`, `transport`, `digest`, and mirror provenance), `state`,
`reused_build`, `resolve_probe` if there was one, and `receipt`. The receipt directory also holds `plan.json`,
`spec.json` (the exact `CreateImageBuild` body) and `Dockerfile.lavas`.

A build that ended `FAILED`/`CANCELLED`/`DELETED` is `IMAGE_BUILD_FAILED`, and
repeating the same context reports the same build again (as in willmat):
change the context to build anew. Only a build that molq itself cancelled when its
wait expired is repeated. Other errors: `IMAGE_BUILD_REJECTED` (Lavas
refused the create: RetCode 1xxxx/20001, HTTP 400/401/403/422, or willmat's
backend-validation messages `insufficient target image` and `invalid docker
image in FROM instruction`; when the exact name and target are absent the
next call retries), `OUTCOME_UNKNOWN` (create sent without
a trustworthy answer; the next call reconciles by name, and if Lavas lists no such
build the error names the `receipt` to delete once you know that none runs),
`IMAGE_BACKEND_UNAVAILABLE` (Lavas or Harbor unreachable; a creation that was never
sent is simply repeated by the next call),
`AUTH_REQUIRED` (the key is missing, or Lavas refuses it on a read).

### Private target project

A Lavas account may only push to projects it owns; on this deployment that is
`personal-<user>`, which can be private (anonymous Harbor reads answer 401).
With `image_build.digest_from_build_log: true` (wisehub's `[harbor]
digest_from_build_log` convention) the program then deviates from willmat,
which reads the target from Harbor:

| willmat (target read from Harbor) | molq with a private target |
|---|---|
| An existing target tag without a receipt is refused | Harbor cannot say; existence and reuse are decided by ImageBuild records (exact name and target) and the receipts. The receipt records `target_check` |
| Outcome from `GetImageBuild` | Also from the build log: the target's `pushing manifest for <target>@sha256:… done` line followed by `Scanning supported plugins` is success, `failed to solve` / `did not complete successfully: exit code` is failure (`state_source: build log`). Lines that the commands of the Dockerfile print (`#7 1.234 …`) do not count. Lavas was observed keeping `ACCEPTED` long after the push. |
| Digest of the target from Harbor | The build log must name exactly one pushed digest for the exact target (`pushed_digest`), else `IMAGE_DIGEST_UNVERIFIED`; a log that cannot be read is `IMAGE_BACKEND_UNAVAILABLE`, and the next call continues. Because Lavas may re-tag a relabelled image after its scan, the digest the tag finally names is read by a **resolve probe**: an ImageBuild `molq-resolve-<hash of the tag>` with `FROM <target>` and `RUN exit 1`, whose log shows `resolve <target>@sha256:… done`; the probe pushes nothing and is cancelled at once, again whenever it leaves a terminal state (Lavas re-runs failed builds; a cancelled probe was observed going back to `PENDING`). The returned reference uses the probe's digest; `digest_source` records both |
| Approved image checked against Harbor on reuse | The receipt is the evidence (`target_check: receipt` for a `lock`) |

Base images stay in public projects and are still read and re-checked
anonymously. Without `digest_from_build_log`, a 401/403 on the target is
`IMAGE_BACKEND_UNAVAILABLE` and nothing is created.

### Resolving a tag (`resolve`)

`molq image resolve CLUSTER REFERENCE` returns the digest a Harbor tag
names now, building and pushing nothing. A reference already pinned by digest
is returned unchanged. A public tag is read from Harbor anonymously. When
Harbor answers 401/403 (a private project) and `digest_from_build_log` is set,
the tag is read with the user's own Lavas account by the same resolve probe
as above (an ImageBuild `FROM <tag>` / `RUN exit 1`, cancelled at once; the
owner is verified first). `details.source` says which: `harbor`,
`lavas resolve probe (Harbor read denied)` or `already pinned`. A missing tag
is `INVALID_INPUT`; a probe naming no single digest is `IMAGE_DIGEST_UNVERIFIED`.
If the answer to the probe's creation is lost, the probe is found by its name and
used; if it is not found, the error is `OUTCOME_UNKNOWN` and names it (`probe`).
`cancel_settled` is null for a probe that was still not cancelled at the end, and
`log_error` says why its log could not be read. Probes of one tag take turns, and each
first cancels one that a killed program left running.

### ImageBuild wire shapes

- `CreateImageBuild`: `{"Action", "ImageBuild": {"Resources": {"Cpu",
  "Memory", "Gpu": 0, "ResourceGroups", "MachineType": []}, "Dockerfile":
  <text>, "Name", "ImageNames": [target], "Comment", "Labels"}}` →
  `{"ImageBuild": {"Id", "Name", "State", "ImageNames", "Namespace", ...}}`.
- `ListImageBuilds`: `{"Action", "Page", "PageSize": 100, "Sort": null,
  "Name"}` → `{"ImageBuilds", "TotalSize"}`. All pages are read; a list that ends
  before its total is an error.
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
