# Lavas

Lavas support in the molq package (`molq.lavas`) is built on molq's two hooks:

- **Job submission**: an [external Scheduler](external-schedulers.md)
  (`molq-scheduler-lavas`) that runs each Job on a Lavas agent sandbox.
- **Image building**: the `lavas` [image preparer](external-schedulers.md#image-preparation)
  (`molq.image_preparers` entry point, `molq.lavas.image:LavasImagePreparer`),
  which builds digest-addressed images with Lavas ImageBuild.

Lavas is an external Scheduler shipped in the molq package as `molq.lavas`. molq's Go serve process starts `molq-scheduler-lavas`
as a long-lived child process for each Lavas cluster and forwards every
Scheduler call to it as JSON-RPC 2.0 over stdio (the `scheduler.*` methods in
molq's contract). The Go core has no Lavas code.

Each molq Job runs on one **Lavas agent sandbox**, following the
willmat-pipeline agent-sandbox specification (`scheduler/adapters/rollout.py`
`make_config` and the question-review `run`, `scheduler/service/cpu_budget.py`).
The sandbox mounts no shared storage: inputs and the run directory are staged
in through the sandbox file API, and the run directory is staged back out
before the sandbox is deleted. The plugin talks raw HTTP and does not depend on the `lavas` SDK; the wire shapes
below are confirmed from the SDK source (lavas 0.12.0) and runara's Lavas
backend, which willmat/taskpipeline use.

## Lifecycle

```
submit      whoami == owner -> [CPU reservation] -> CreateSandboxTemplate molq-<run_id>
            -> CreateAgentSandbox (labels) -> state queued
query       PENDING                      -> queued
            RUNNING, nothing started     -> send missing input packs
                                            -> start script: lock, guard,
                                            launch detached: unpack, then command -> running
            RUNNING, command running     -> running
            RUNNING, exit code recorded  -> stage out (tar, sha256, safe unpack)
                                            -> receipt -> verified cleanup -> terminal
            EXPIRED / FAILED / DELETED   -> receipt -> verified cleanup -> timed_out/failed
cancel      whoami == owner -> receipt (cancelled) -> verified cleanup -> accepted
```

The plugin keeps no memory between calls. Everything it needs is on the
platform or in the run directory, so each step is idempotent: repeated
queries, concurrent queries and a restarted plugin all continue where the last
call stopped.

- **Start lock.** The start script creates `/var/tmp/molq-lavas/<run_id>` in
  the sandbox with `mkdir`; only the call that creates it unpacks and launches.
  A second call finds it and removes only its own upload.
- **Host lock.** Within the serve host, one `flock` per run
  (`$TMPDIR/molq-lavas-locks/<run_id>.lock`) serializes start, stage-out,
  cleanup and cancel. A query that finds the run locked reports it as is
  (`native_diagnostic.phase = "busy"`) without waiting. The lock dies with
  the process.
- **Receipt.** `<run dir>/.molq-lavas.json` records the outcome (state, exit
  code, failure reason) before cleanup, and `cleanup_verified` after it. A
  terminal state is reported only from a receipt whose cleanup is verified.
- **Submission record.** `<run dir>/.molq-lavas-submit.json` holds the job
  spec and molq's allocation script, which the start step needs.

Staging runs inside queries. The serve process waits
at most `external.timeout_seconds` for one call and 120 s for one shared query,
and kills a plugin that stays silent for that whole time. Sending inputs is
therefore cut into steps of at most `stage_step_seconds`: a query sends what it
can, reports `native_diagnostic.progress`, and the next one continues with the
pieces the sandbox does not hold yet, even after the plugin was killed. Staging
out is one step; set `external.timeout_seconds` above the time the largest run
directory needs (for example 600).

Lavas removes a deleted sandbox from `ListAgentSandboxes`. A query for a
sandbox Lavas no longer lists is answered from the receipt in the project's
run directories, so a finished run stays observable (and an unverified
cleanup is retried) after its sandbox is gone. Lock files are small and stay
in `$TMPDIR` until the OS cleans it.

## Input packs

An input directory is not sent as one archive. It is cut into gzip tars of
neighbouring files (about 256 files or 32 MiB each), named by the identity of
their members: path, size, mode, mtime, ctime and inode. Packs are kept in
`input_cache` on the serve host. The cuts follow the paths, so changing one
file rebuilds one pack, and jobs that use the same input reuse all of them. Up
to eight packs are built and sent at a time, in pieces of half the runtime's upload
limit; a piece the sandbox already holds with the right size is not sent
again. Directories (modes, times, empty ones) are a pack of their own, unpacked
last. The sandbox unpacks after the start script has returned; a damaged pack
ends the run `failed` before the command starts.

Everything below the source is sent, including build output: point `mounts` at
what the job needs. An input is read when the sandbox starts, not at submit.

## Mapping

| molq | Lavas agent sandbox |
|---|---|
| `execution.container.image` (digest only) | Template `Spec.Image`: the `repo:tag` resolved from Harbor (see [Image resolution](#image-resolution)). `validate` rejects a Job without `container` or with an image outside the internal Harbor |
| `resources.tasks × cpus_per_task`, `memory_bytes` | `Spec.Resources.Cpu`, `.Memory` exactly as asked (memory rounded up to GiB); molq adds no headroom, floor or cap, and Lavas decides what fits. Without `memory_bytes` no `Memory` is sent |
| `resources.accelerators` (kind `gpu`) | `Spec.Resources.Gpu`, the sum of the quantities; a `model` becomes `MachineTypes`. Other kinds are rejected. Without accelerators `Gpu` is 0, as in willmat |
| `resources.nodes` | Must be 1 |
| `resources.time_limit_seconds` | Sandbox lifetime = limit; without a limit, `lifetime_seconds`. molq sends it unchanged as the wire field `TtlSeconds`, which Lavas reads in seconds. Must be more than `stage_reserve_seconds` (it includes staging). The command is stopped `stage_reserve_seconds` before the sandbox expires and the run is reported `timed_out` |
| `scheduling.partition` | `Spec.Resources.ResourceGroup`; omitted, the cluster's `resource_group` |
| `scheduling.account` | `Spec.Resources.UserGroup`; omitted, the cluster's `user_group`. A [project binding](configuration.md#preferences) sets it per project |
| `scheduling.name` | label `molq-name` |
| `execution.container.env` | `Spec.Env` and exported by the runner, on top of willmat's `OMP_NUM_THREADS`, `OPENBLAS_NUM_THREADS`, `MKL_NUM_THREADS` = 1 and `OMPI_ALLOW_RUN_AS_ROOT(_CONFIRM)` = 1 (the job wins) |
| `execution.container.workdir` | The runner `cd`s there; default the run directory |
| `execution.container.mounts` | Read-only inputs, copied into the sandbox at `target` before start (see [Input packs](#input-packs)). `read_only` is required and `source` must be under a shared root |
| units | A single plain argv unit is executed directly. Anything else runs molq's allocation script |
| `request_key` | label `molq-request-key`. `recover_submission` finds sandboxes by run-ID label and this label |
| storage | `Spec.Storage = {"ExcludeMountPaths": exclude_mount_paths}`. willmat's `storage_types: []` and `mount_overrides: []` are empty, so (as runara sends them) no storage type and no override is selected |
| template/sandbox | Template `molq-<run_id>` (`Replicas 0`, `PreemptionClass PROTECTED`, SDK defaults). Labels on both: `managed-by=molq`, `molq-run-id`, `molq.image-digest` |
| native ID | The sandbox ID (`agent-sandbox-...`) |
| `connect` | Unsupported: an agent sandbox exposes an HTTP runtime, not SSH |

### Wire shapes

- Base URL `http://api.lavas.will`, header `X-API-Key`. `/dynamic` answers
  `{RetCode, Msg, ReqUuid, Result}`.
- `CreateSandboxTemplate`: `{"Action", "Name", "Spec", "Replicas", "IsPublic",
  "Description", "Labels", "PreemptionClass"}`.
- `CreateAgentSandbox`: `{"Action", "TemplateRef", "TtlSeconds", "Labels"}`. `TtlSeconds` is the sandbox lifetime in seconds.
- `ListAgentSandboxes`: `{"Action", "page_size", "page_number", "id",
  "label_selector"}` → `{"Sandboxes", "TotalCount"}`.
- `DeleteAgentSandbox {"id"}`, `DeleteSandboxTemplate {"name"}`,
  `GetSandboxTemplate {"name"}`. A missing template answers RetCode 20003
  with `code = NotFound`.
- Sandbox runtime, below `Status.Endpoint`
  (`/sandbox/<cluster>/<namespace>/<id>/<port>/`) on the same base URL:
  `POST execute/stream/v2 {"command"}` (NDJSON events, output in
  `data_base64`, one `exit` event), `POST upload` (multipart `file`, lands in
  `AGENT_SANDBOX_WORKDIR`, `/app`), `GET download/<name>` (relative to that
  directory). Pieces are half of `AGENT_SANDBOX_MAX_UPLOAD_BYTES` /
  `AGENT_SANDBOX_MAX_DOWNLOAD_BYTES` (32 / 64 MiB).

## What a job receives

No shared storage is mounted. Before the command starts, the plugin sends:

- the run directory at **its host path** (so absolute paths in the job stay
  valid), with whatever the host run directory holds, minus the plugin's own
  files;
- each declared input (`container.mounts`), copied from its host `source` to
  its `target` ([input packs](#input-packs));
- the preparation script (`prepare.sh`), the runner (`run.sh`) and molq's allocation script in
  `/var/tmp/molq-lavas/<run_id>`.

**Fail closed.** Before unpacking anything, the start script checks that no configured shared root is visible in the sandbox (`test -e` on each, like
willmat's private-bundle guard). If one is, the job never starts and the run
ends `failed` with a diagnostic, after cleanup.

`prepare.sh` starts detached (`nohup setsid bash prepare.sh &`, grouped with
`{ ...; }`), puts the inputs in place and becomes the runner, which redirects the command's output to `<run dir>/stdout` and
`<run dir>/stderr`, and writes the exit code to the control directory when
the command ends. The command runs under `timeout` until `stage_reserve_seconds`
before the sandbox's `ShutdownTime`.

`submit` refuses (`INVALID_INPUT`) a job whose environments or script contain
the Lavas API key or a variable named like `api_key_env`. No registry
credentials are passed; Lavas pulls the image.

## What comes back

When the exit code is recorded (or the runner died without one), the plugin
packs the sandbox run directory (`tar -czf`), reads its SHA-256 and size,
downloads it (split into pieces when large), checks the checksum, and unpacks
it following willmat `extract_submission`:

- only regular files and directories with relative paths inside the archive;
  devices, FIFOs, absolute paths, `..` and links pointing outside are refused;
- a link to a regular file in the same archive becomes a copy, never a host
  link;
- the total size is bounded by `max_output_bytes`;
- the archive is unpacked into a fresh sibling directory first, and only a
  fully valid archive replaces entries of the host run directory. The
  plugin's receipt and submission record are never taken from the archive.

A refused archive ends the run `failed` (`stage-out refused: ...`) with the
host run directory untouched. A transient failure (network, checksum
mismatch) is retried by the next query.

## States

| Situation | molq state |
|---|---|
| `PENDING` | `queued` |
| `RUNNING` (starting, running, staging) | `running` |
| `CHECKPOINTING`, `SUSPENDED`, `RESTORING` | `running` |
| exit 0, staged out, cleanup verified | `succeeded`, `exit_code` 0 |
| exit ≠ 0 | `failed`, `exit_code`, `failure_reason: failed` |
| stopped at the deadline | `timed_out`, `failure_reason: timeout` |
| runner ended without an exit code | `failed`, results still staged out |
| guard failed, or stage-out refused | `failed` with `native_diagnostic.error` |
| `EXPIRED` before staging out | `timed_out` (results lost) |
| `FAILED` / `DELETED` before staging out | `failed` (results lost) |
| cancelled | `cancelled` |
| outcome known, cleanup **not** verified | `unknown`, `native_diagnostic.cleanup_verified: false` |
| no `project_root` in the query (for example `history`) | the sandbox state only; never terminal |

`raw_state` is `SANDBOX_STATE_<state>`, with `/<phase>` while the plugin
works on the run and `/finished` once it reports a final outcome.

## Cleanup

Exactly as willmat:

1. `POST /api_keys/verify`; the username must equal `owner`. Otherwise
   nothing is deleted.
2. Delete every sandbox labelled `managed-by=molq, molq-run-id=<run_id>`
   whose state is not `DELETED`/`EXPIRED`, and the template `molq-<run_id>`.
3. List again. Cleanup is verified only when every remaining sandbox is
   `DELETED`/`EXPIRED` and `GetSandboxTemplate` answers NotFound.

An unverified cleanup is recorded in the receipt and reported as `unknown`
with the remaining resources; each later query retries it. `cancel` is the
same verified delete: unverified, it raises `OUTCOME_UNKNOWN`; under another
account it raises `PERMISSION_DENIED`.

If `CreateAgentSandbox` itself ends with an unknown outcome and no sandbox
exists, the template `molq-<run_id>` (labelled like the sandbox, 0 replicas,
holding no resources) stays until it is deleted by hand.

## CPU budget

To limit the GPUs or CPUs molq's own jobs use together, set `gpu_budget` or
`cpu_budget` in molq's [settings](configuration.md#budgets): they hold for every
cluster and jobs without room wait. The cluster option here is only for sharing
one CPU cap with willmat.

With `cpu_budget` set to a willmat cpu-budget settings file
(`{"enabled", "max_cpu", "state"}`, for example willmat's
`configs/cpu-budget.runtime.json`), `submit` reserves the sandbox CPUs in the
same SQLite ledger willmat uses (`reservations` table: `kind='sandbox'`,
`owner='molq:<run_id>'`), binds the sandbox ID after creation, and releases
the row only after verified cleanup. A submit that does not fit is rejected
(`SUBMISSION_REJECTED`, with `used_cpu`/`max_cpu`) without waiting; nothing is
created. A creation that was rejected or never sent releases the row; an
unknown outcome keeps it. willmat's reaper never touches these rows.

## Image resolution

Lavas pulls only `repo:tag` and refuses digests, while a molq Job names
`repo@sha256:<64 hex>`. For each render and submit the plugin resolves the
tag:

1. **Override.** An `image_tags` entry for the exact reference is used as is
   (it may name any registry). It is checked against Harbor only with
   `harbor_check: true`.
2. **Built images.** An image the `lavas` preparer built is named by its
   entry in the `built_images` registry file (`<repo>@sha256:<digest>` →
   `<repo>:pipeline-*` target tag). This is the only way to resolve an image
   in a **private** Harbor project, which anonymous reads cannot see.
3. **Harbor.** Otherwise the image must be on the configured Harbor
   (`harbor.host`; a `harbor.aliases` host is rewritten to it). The plugin
   reads the artifact by digest, anonymously:
   `GET <harbor api>/api/v2.0/projects/<project>/repositories/<repo, URL-encoded twice>/artifacts/sha256:<digest>?with_tag=true&with_immutable_status=true`,
   and picks one of its tags, in this order:
   - `pipeline-*`, the content-addressed tag of the `lavas` image preparer;
   - `mirror-*`, willmat's content-addressed mirror tag;
   - a tag Harbor marks immutable;
   - any other tag, by name.

   `latest` is never used. A digest Harbor does not know, or one with no
   usable tag, is refused (`SCHEDULER_UNSUPPORTED`); an unreachable Harbor is
   `SCHEDULER_UNAVAILABLE`.
4. **Check before create.** Right before `CreateSandboxTemplate`, `submit`
   reads the chosen tag again (`.../artifacts/<tag>`) and refuses
   (`SUBMISSION_REJECTED`) a tag that no longer names the pinned digest. This
   is always done for a Harbor- or `built_images`-resolved tag and, with
   `harbor_check`, for an override. When Harbor denies the read (401/403) of
   a `built_images` tag, the check relies on the build receipt instead: the
   receipt named by the entry must still record `state: SUCCEEDED`, this
   image and this target, or the submission is refused.

`submit` records how the tag was chosen and checked under `image`
(`reference`, `tag`, `source`, `check`) in `<run dir>/.molq-lavas-submit.json`.
`render` needs Harbor (no key) unless the image has an override or a
`built_images` entry.

## Image preparation (`lavas` preparer)

The preparer follows willmat-pipeline `images/build.py` (with
`images/lavas_api.py`, `images/mirrors.py` and `scheduler/deployment.py`). It
talks raw HTTP like the Scheduler and does not use the `lavas` SDK.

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
passed as `LavasImagePreparer(cluster_file)`); its `external.config` must have
an `image_build` section. The API key comes from `api_key_env`, as for the
Scheduler.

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
| CPU reservation `kind='image'` before create, bound to the build ID, released on a terminal state or when the backend rejected and nothing exists | Same, with `cpu_budget`; owner `molq:image:<build key>` |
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
reservation is released and the next call retries), `OUTCOME_UNKNOWN` (create sent without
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
| Outcome from `GetImageBuild` | Also from the build log: the target's `pushing manifest for <target>@sha256:… done` line followed by `Scanning supported plugins` is success, `failed to solve` / `did not complete successfully: exit code` is failure (`state_source: build log`). Lavas was observed keeping `ACCEPTED` long after the push. The CPU reservation is then released by willmat's reaper once Lavas reports the build terminal |
| Digest of the target from Harbor | The build log must name exactly one pushed digest for the exact target (`pushed_digest`), else `IMAGE_DIGEST_UNVERIFIED`. Because Lavas may re-tag a relabelled image after its scan, the digest the tag finally names is read by a **resolve probe**: an ImageBuild `molq-resolve-<stamp>` with `FROM <target>` and `RUN exit 1`, whose log shows `resolve <target>@sha256:… done`; the probe pushes nothing and is cancelled at once, again whenever it leaves a terminal state (Lavas re-runs failed builds; a cancelled probe was observed going back to `PENDING`), and its CPU reservation is released only after three consecutive terminal reads. The returned reference uses the probe's digest; `digest_source` records both |
| Approved image checked against Harbor on reuse | The receipt is the evidence (`target_check: receipt` for a `lock`) |

Base images stay in public projects and are still read and re-checked
anonymously. Without `digest_from_build_log`, a 401/403 on the target is
`IMAGE_BACKEND_UNAVAILABLE` and nothing is created.

Every approved image (public or private) is added to the `built_images`
registry when the cluster config names one. The file is
`{"schema_version": 1, "images": {"<repo>@sha256:<digest>": {"tag",
"build_id", "receipt", "context_sha256", "digest_source", "pushed_digest"}}}`;
entries are written under a file lock and never change tag.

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

## Configuration

| Key | Meaning |
|---|---|
| `api` | Base URL, default `http://api.lavas.will` |
| `api_key_env` | Variable holding the API key (required) |
| `resource_group`, `user_group` | Sandbox defaults (required) |
| `owner` | Lavas account that owns the sandboxes (required) |
| `shared_roots` | Host roots of job directories and inputs (required); each must lie at or below an `exclude_mount_paths` entry |
| `exclude_mount_paths` | Default `["/mdata", "/mdata_ec", "/WillRawData4"]` |
| `input_cache` | Host directory of input packs, default `$XDG_CACHE_HOME/molq-lavas/inputs` (`~/.cache/...`) |
| `input_cache_bytes` | Packs unused for an hour are dropped above this size, default 20 GiB |
| `stage_step_seconds` | Longest time one query sends inputs, default 40; keep it below `external.timeout_seconds` |
| `lifetime_seconds` | Lifetime without a time limit, default 86400, more than `stage_reserve_seconds` |
| `stage_reserve_seconds` | Lifetime kept for staging out, default 600 |
| `max_output_bytes` | Stage-out bound, default 20 GiB |
| `transfer_timeout_seconds` | One sandbox command or transfer, default 300 |
| `timeout_seconds` | One control-plane request, default 30 |
| `cpu_budget` | willmat cpu-budget settings file (optional) |
| `harbor_check` | Also verify an `image_tags` override tag → digest before create, default false (Harbor-resolved tags are always verified) |
| `image_tags` | Optional override: `repo@sha256:<digest>` → `repo:tag` of the same repository |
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
| `built_images` | Registry file of built images; the preparer writes it, the Scheduler resolves from it (absolute path, optional) |
| `insecure_skip_verify`, `ca_file`, `pin_sha256` | TLS for `https://` URLs (as before) |

**Migration from the batch-job plugin.** `storage` (types, isolate modes,
mount paths, shared roots) and `ttl_seconds` are removed and rejected with a
message. So is `ttl_unit`: molq always sends `TtlSeconds` in seconds. Move
`storage.shared_roots` to top-level `shared_roots`, add `owner`, and drop the
rest.

## Mutation outcomes

- Nothing was sent (connect, TLS or pin failure, missing key): not applied.
- HTTP 400/401/403/422, or `RetCode` 1xxxx or 20001: rejected
  (`SUBMISSION_REJECTED` / `CANCEL_REJECTED`), not applied.
- Anything else after sending: `OUTCOME_UNKNOWN`; molq reconciles through
  `recover_submission` (run-ID and request-key labels).

## TLS and credentials

- The internal API is plain HTTP. For `https://`, TLS is verified unless
  `insecure_skip_verify` (the Lavas manual's setting for `*.will`); `ca_file`
  and `pin_sha256` work as before.
- The key is read only from `api_key_env`, only when a request is sent.
  `render` needs no key; it reads Harbor anonymously unless the image has an
  `image_tags` override.

## Read-only connectivity check

```sh
molq-scheduler-lavas --check --config lavas-cluster.json
# {"username": "...", "valid": true}
```

## Register the cluster and run a dry run

```sh
molq --registry ./registry.db cluster register --definition @lavas-cluster.json
molq --registry ./registry.db --json job preview lavas \
  --project-root /mdata/<user>/project \
  --spec '{"resources":{"tasks":2,"cpus_per_task":1,"memory_bytes":"4000000000"},
           "execution":{"container":{"image":"harbor.will/wise/compute@sha256:<64 hex>"},
                        "units":[{"id":"main","command":{"kind":"argv","argv":["python","-V"]}}]}}'
```

`result.script` is the JSON list `[CreateSandboxTemplate, CreateAgentSandbox]`
that `job submit` would send. Clusters with `transport: none` have no
serve-side file I/O; read results from the run directory on the serve host.

## Residual risk and unconfirmed points

- Lavas refuses a target project the account cannot push to with
  `insufficient target image`. For a private target project the image digest
  is Lavas' resolve answer and the build log, not a Harbor read; Harbor
  credentials are not supported. A private image that molq did not build
  (no `built_images` entry) cannot be resolved; give it an `image_tags`
  override.
- The build-log line formats are those observed by wisehub; a Lavas change
  in them makes a private build `IMAGE_DIGEST_UNVERIFIED` rather than wrong.

- Lavas injects its own environment (proxies, pip index) into sandboxes.
- The runner is detached with `nohup setsid`; whether the runtime ever kills
  detached processes is not documented. A runner that disappears without an
  exit code is reported `failed`.
- An exit code of 124 at or after the deadline is reported as a timeout.
