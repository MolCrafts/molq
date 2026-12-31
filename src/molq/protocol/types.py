"""Generated from protocol/contract.json; edit its declarative source."""

from __future__ import annotations

from typing import Any, Literal, NotRequired, TypedDict


class Command0(TypedDict):
    """Canonical wire shape."""

    kind: Literal["argv"]
    argv: list[str]


class Command1(TypedDict):
    """Canonical wire shape."""

    kind: Literal["shell"]
    command: str


class Command2(TypedDict):
    """Canonical wire shape."""

    kind: Literal["script"]
    text: str


Command = Command0 | Command1 | Command2


class Accelerator(TypedDict):
    """Canonical wire shape."""

    kind: Literal["gpu", "nvidia_mps"]
    quantity: int
    scope: Literal["per_node", "total"]
    model: NotRequired[str]


class Resources(TypedDict):
    """Canonical wire shape."""

    nodes: NotRequired[int]
    tasks: NotRequired[int]
    cpus_per_task: NotRequired[int]
    memory_bytes: NotRequired[str]
    time_limit_seconds: NotRequired[int]
    accelerators: NotRequired[list[Accelerator]]


class FileLocation(TypedDict):
    """Canonical wire shape."""

    cluster: NotRequired[str]
    path: str
    root: NotRequired[str]


class JobRef(TypedDict):
    """Canonical wire shape."""

    registry_id: str
    cluster_id: str
    native_id: str
    incarnation: str
    project_root: NotRequired[str]
    run_id: NotRequired[str]


class Dependency(TypedDict):
    """Canonical wire shape."""

    ref: JobRef
    condition: Literal["after", "after_success", "after_failure", "after_started"]


class JobArray(TypedDict):
    """Canonical wire shape."""

    indices: list[int]
    max_concurrent: NotRequired[int]


class Scheduling(TypedDict):
    """Canonical wire shape."""

    name: NotRequired[str]
    comment: NotRequired[str]
    partition: NotRequired[str]
    account: NotRequired[str]
    qos: NotRequired[str]
    reservation: NotRequired[str]
    priority: NotRequired[int]
    exclusive: NotRequired[bool]
    array: NotRequired[JobArray]
    requeue: NotRequired[bool]
    dependencies: NotRequired[list[Dependency]]


class Launch(TypedDict):
    """Canonical wire shape."""

    kind: Literal["direct", "mpi"]
    ranks: NotRequired[int]
    threads: NotRequired[int]


class Placement(TypedDict):
    """Canonical wire shape."""

    tasks: NotRequired[int]
    cpus_per_task: NotRequired[int]


class ExecutionUnit(TypedDict):
    """Canonical wire shape."""

    id: str
    command: Command
    env: NotRequired[dict[str, str]]
    cwd: NotRequired[str]
    stdout: NotRequired[str]
    stderr: NotRequired[str]
    launch: NotRequired[Launch]
    placement: NotRequired[Placement]


class Plan0(TypedDict):
    """Canonical wire shape."""

    kind: Literal["unit"]
    ref: str


class Plan1(TypedDict):
    """Canonical wire shape."""

    kind: Literal["sequence", "parallel"]
    children: list[Plan]


Plan = Plan0 | Plan1


class GPUWatchdog(TypedDict):
    """Canonical wire shape."""

    interval_seconds: NotRequired[int]
    grace_seconds: NotRequired[int]
    idle_below_percent: NotRequired[int]
    idle_seconds: NotRequired[int]
    action: NotRequired[Literal["record", "terminate"]]


class Watchdog(TypedDict):
    """Canonical wire shape."""

    gpu: GPUWatchdog


class Execution(TypedDict):
    """Canonical wire shape."""

    units: list[ExecutionUnit]
    plan: NotRequired[Plan]
    env: NotRequired[dict[str, str]]
    cwd: NotRequired[str]
    watchdog: NotRequired[Watchdog]
    container: NotRequired[Container]


class ContainermountsItem(TypedDict):
    """Canonical wire shape."""

    source: str
    target: str


class Container(TypedDict):
    """Canonical wire shape."""

    image: str
    mounts: NotRequired[list[ContainermountsItem]]


class JobSpec(TypedDict):
    """Canonical wire shape."""

    resources: NotRequired[Resources]
    scheduling: NotRequired[Scheduling]
    execution: Execution


class Defaults(TypedDict):
    """Canonical wire shape."""

    resources: NotRequired[Resources]
    scheduling: NotRequired[SchedulingDefaults]
    env: NotRequired[dict[str, str]]
    cwd: NotRequired[str]


class Program(TypedDict):
    """Canonical wire shape."""

    command: list[str]
    config: NotRequired[dict[str, Any]]


SchedulerName = Literal["shell", "slurm", "pbs", "lsf"]


class TransportDefinition0(TypedDict):
    """Canonical wire shape."""

    kind: Literal["local"]


class TransportDefinition1(TypedDict):
    """Canonical wire shape."""

    kind: Literal["ssh"]
    alias: str


TransportDefinition = TransportDefinition0 | TransportDefinition1 | Program


class Capacity(TypedDict):
    """Canonical wire shape."""

    cpus: int
    memory_bytes: NotRequired[str]
    bind: NotRequired[bool]
    gpus: NotRequired[int]


class Lifecycle(TypedDict):
    """Canonical wire shape."""

    command: list[str]
    config: NotRequired[dict[str, Any]]
    idle_seconds: NotRequired[int]


class ClusterDefinition(TypedDict):
    """Canonical wire shape."""

    name: str
    scheduler: SchedulerName | Program
    transport: NotRequired[TransportDefinition]
    defaults: NotRequired[Defaults]
    launcher: NotRequired[Literal["srun", "mpirun", "mpiexec"]]
    pbs_dialect: NotRequired[Literal["openpbs"]]
    capacity: NotRequired[Capacity]
    lifecycle: NotRequired[Lifecycle]
    image: NotRequired[Program]


class SchedulingDefaults(TypedDict):
    """Canonical wire shape."""

    name: NotRequired[str]
    comment: NotRequired[str]
    partition: NotRequired[str]
    account: NotRequired[str]
    qos: NotRequired[str]
    reservation: NotRequired[str]
    priority: NotRequired[int]
    exclusive: NotRequired[bool]
    requeue: NotRequired[bool]
    dependencies: NotRequired[list[Dependency]]


class Preset(TypedDict):
    """Canonical wire shape."""

    resources: NotRequired[Resources]
    scheduling: NotRequired[SchedulingDefaults]
    env: NotRequired[dict[str, str]]
    cwd: NotRequired[str]
    note: NotRequired[str]
    cluster: NotRequired[str]


class ProjectBinding(TypedDict):
    """Canonical wire shape."""

    defaults: Defaults
    note: NotRequired[str]


class ErrorData(TypedDict):
    """Canonical wire shape."""

    kind: str
    message: str
    outcome: Literal["not_applied", "applied", "unknown"]
    context: dict[str, Any]


class Freshness(TypedDict):
    """Canonical wire shape."""

    status: Literal["live", "cached", "unavailable"]
    age_seconds: float


class Completion(TypedDict):
    """Canonical wire shape."""

    all_confirmed_terminal: bool
    successful: bool | None


FailureReason = Literal[
    "out_of_memory",
    "node_failure",
    "preempted",
    "timeout",
    "cancelled",
    "boot_failure",
    "deadline",
    "failed",
]


class JobSnapshot(TypedDict):
    """Canonical wire shape."""

    ref: JobRef
    state: Literal[
        "queued", "running", "succeeded", "failed", "cancelled", "timed_out", "unknown"
    ]
    terminal: bool
    observed_at: str
    freshness: Freshness
    source: Literal["queue", "accounting", "shell_receipt", "absent", "unavailable"]
    raw_state: str
    native_diagnostic: NotRequired[dict[str, Any]]
    failure_reason: NotRequired[FailureReason]
    exit_code: int | None
    name: NotRequired[str | None]
    comment: NotRequired[str | None]
    submitted_at: NotRequired[str | None]
    started_at: NotRequired[str | None]
    ended_at: NotRequired[str | None]
    estimated_start_at: NotRequired[str | None]
    partition: NotRequired[str | None]
    account: NotRequired[str | None]
    qos: NotRequired[str | None]
    error: NotRequired[ErrorData]


class Coverage(TypedDict):
    """Canonical wire shape."""

    complete: bool
    errors: list[ErrorData]


class ObservedChange(TypedDict):
    """Canonical wire shape."""

    cursor: str
    observed_at: str
    ref: JobRef
    previous_state: str | None
    state: str
    terminal: bool


class ObservationResultquery(TypedDict):
    """Canonical wire shape."""

    since: str
    until: str
    time_field: Literal["ended_at"]
    account_scope: Literal["current_target_user"]
    source: Literal["accounting", "registry"]
    observed_at: str
    freshness: Freshness
    limit: int


class ObservationResult(TypedDict):
    """Canonical wire shape."""

    query: NotRequired[ObservationResultquery]
    snapshots: list[JobSnapshot]
    coverage: Coverage
    completion: Completion
    changes: NotRequired[list[ObservedChange]]
    cursor: NotRequired[str]
    resync: NotRequired[bool]
    next_after: NotRequired[str | None]


class ClusterRecordmachinejobsItem(TypedDict):
    """Canonical wire shape."""

    job: str
    state: Literal["opening", "open", "closing", "closed"]
    since: NotRequired[str]
    error: NotRequired[ErrorData]


class ClusterRecordmachine(TypedDict):
    """Canonical wire shape."""

    state: Literal["opening", "open", "closing", "closed"]
    since: NotRequired[str]
    error: NotRequired[ErrorData]
    jobs: NotRequired[list[ClusterRecordmachinejobsItem]]


class ClusterRecord(TypedDict):
    """Canonical wire shape."""

    name: str
    scheduler: SchedulerName | Program
    transport: NotRequired[TransportDefinition]
    defaults: NotRequired[Defaults]
    launcher: NotRequired[Literal["srun", "mpirun", "mpiexec"]]
    pbs_dialect: NotRequired[Literal["openpbs"]]
    capacity: NotRequired[Capacity]
    lifecycle: NotRequired[Lifecycle]
    image: NotRequired[Program]
    id: str
    revision: int
    machine: NotRequired[ClusterRecordmachine]


class Connection(TypedDict):
    """Canonical wire shape."""

    host: str
    user: NotRequired[str]
    port: NotRequired[int]
    proxy_jump: NotRequired[str]
    identity_file: NotRequired[str]


class LifecycleReply0result(TypedDict):
    """Canonical wire shape."""

    state: NotRequired[Literal["opening", "open", "closed"]]
    connection: NotRequired[dict[str, Any]]
    reason: NotRequired[str]


class LifecycleReply0(TypedDict):
    """Canonical wire shape."""

    result: LifecycleReply0result


class LifecycleReply1(TypedDict):
    """Canonical wire shape."""

    error: ErrorData


LifecycleReply = LifecycleReply0 | LifecycleReply1

ImageReference = str


class ImageReply0result(TypedDict):
    """Canonical wire shape."""

    reference: NotRequired[ImageReference]
    details: NotRequired[dict[str, Any]]


class ImageReply0(TypedDict):
    """Canonical wire shape."""

    result: ImageReply0result


class ImageReply1(TypedDict):
    """Canonical wire shape."""

    error: ErrorData


ImageReply = ImageReply0 | ImageReply1


class SchedulerMessage0run(TypedDict):
    """Canonical wire shape."""

    argv: list[str]
    input: NotRequired[str]


class SchedulerMessage0(TypedDict):
    """Canonical wire shape."""

    run: SchedulerMessage0run


class SchedulerMessage1result(TypedDict):
    """Canonical wire shape."""

    jobs: NotRequired[list[ProgramJob]]


class SchedulerMessage1(TypedDict):
    """Canonical wire shape."""

    result: SchedulerMessage1result


class SchedulerMessage2(TypedDict):
    """Canonical wire shape."""

    error: ErrorData


SchedulerMessage = SchedulerMessage0 | SchedulerMessage1 | SchedulerMessage2


class ProgramJob(TypedDict):
    """Canonical wire shape."""

    native_id: str
    incarnation: NotRequired[str]
    state: Literal[
        "queued", "running", "succeeded", "failed", "cancelled", "timed_out", "unknown"
    ]
    raw_state: NotRequired[str]
    exit_code: NotRequired[int]
    failure_reason: NotRequired[FailureReason]
    workdir: NotRequired[str]
    submitted_at: NotRequired[str]
    started_at: NotRequired[str]
    ended_at: NotRequired[str]


class MolqHelloParams(TypedDict):
    """Canonical wire shape."""

    pass


class SchemaDiscoverParams(TypedDict):
    """Canonical wire shape."""

    pass


class ClustersListParams(TypedDict):
    """Canonical wire shape."""

    pass


class ClustersGetParams(TypedDict):
    """Canonical wire shape."""

    cluster: str


ClustersRegisterParams = ClusterDefinition


class ClustersUpdateParams(TypedDict):
    """Canonical wire shape."""

    cluster: str
    definition: ClusterDefinition
    expected_revision: int


class ClustersRemoveParams(TypedDict):
    """Canonical wire shape."""

    cluster: str
    expected_revision: int


class ClustersCloseParams(TypedDict):
    """Canonical wire shape."""

    cluster: str
    force: NotRequired[bool]


class JobsValidateParams(TypedDict):
    """Canonical wire shape."""

    cluster: str
    spec: JobSpec
    presets: NotRequired[list[str]]


class JobsPreviewParams(TypedDict):
    """Canonical wire shape."""

    cluster: str
    spec: JobSpec
    presets: NotRequired[list[str]]
    project_root: str
    project_scope: NotRequired[str]


class JobsSubmitParams(TypedDict):
    """Canonical wire shape."""

    cluster: str
    spec: JobSpec
    presets: NotRequired[list[str]]
    request_key: NotRequired[str]
    project_root: str
    project_scope: NotRequired[str]


class JobsGetParams(TypedDict):
    """Canonical wire shape."""

    ref: JobRef
    consistency: NotRequired[Literal["live", "bounded", "cached"]]
    max_age: NotRequired[float]


class JobsGet_ManyParams(TypedDict):
    """Canonical wire shape."""

    refs: list[JobRef]
    consistency: NotRequired[Literal["live", "bounded", "cached"]]
    max_age: NotRequired[float]


class JobsObserveParams(TypedDict):
    """Canonical wire shape."""

    refs: NotRequired[list[JobRef]]
    consistency: NotRequired[Literal["live", "bounded", "cached"]]
    max_age: NotRequired[float]
    cluster: NotRequired[str]
    cursor: NotRequired[str]
    changes_only: NotRequired[bool]
    project_root: NotRequired[str]
    project_scope: NotRequired[str]


class JobsListParams(TypedDict):
    """Canonical wire shape."""

    cluster: str
    project_root: NotRequired[str]
    project_scope: NotRequired[str]
    states: NotRequired[
        list[
            Literal[
                "queued",
                "running",
                "succeeded",
                "failed",
                "cancelled",
                "timed_out",
                "unknown",
            ]
        ]
    ]
    name: NotRequired[str]
    limit: NotRequired[int]
    after: NotRequired[str]


class JobsHistoryParams0(TypedDict):
    """Canonical wire shape."""

    cluster: str
    refs: list[JobRef]


class JobsHistoryParams1(TypedDict):
    """Canonical wire shape."""

    cluster: str
    since: NotRequired[str]
    until: NotRequired[str]
    states: NotRequired[list[Literal["succeeded", "failed", "cancelled", "timed_out"]]]
    name: NotRequired[str]
    limit: NotRequired[int]


JobsHistoryParams = JobsHistoryParams0 | JobsHistoryParams1


class JobsCancelParams(TypedDict):
    """Canonical wire shape."""

    ref: JobRef
    request_key: NotRequired[str]


class JobsRequeueParams(TypedDict):
    """Canonical wire shape."""

    ref: JobRef


class JobsCancel_ManyParams(TypedDict):
    """Canonical wire shape."""

    refs: list[JobRef]


class LogsReadParams(TypedDict):
    """Canonical wire shape."""

    ref: JobRef
    stream: NotRequired[Literal["stdout", "stderr", "gpu", "watchdog"]]
    offset: NotRequired[int]
    limit: NotRequired[int]


class FilesTransferParams(TypedDict):
    """Canonical wire shape."""

    sources: list[FileLocation]
    destination: FileLocation
    options: NotRequired[list[str]]
    timeout_seconds: NotRequired[int]


class FilesStatParams(TypedDict):
    """Canonical wire shape."""

    cluster: str
    path: str
    root: NotRequired[str]


class FilesListParams(TypedDict):
    """Canonical wire shape."""

    cluster: str
    path: str
    root: NotRequired[str]
    with_stat: NotRequired[bool]
    limit: NotRequired[int]
    after: NotRequired[str]


class FilesReadParams(TypedDict):
    """Canonical wire shape."""

    cluster: str
    path: str
    offset: NotRequired[int]
    limit: NotRequired[int]
    root: NotRequired[str]


class FilesWriteParams(TypedDict):
    """Canonical wire shape."""

    cluster: str
    path: str
    data: str
    offset: NotRequired[int]
    root: NotRequired[str]


class FilesMkdirParams(TypedDict):
    """Canonical wire shape."""

    cluster: str
    path: str
    parents: NotRequired[bool]
    exist_ok: NotRequired[bool]
    mode: NotRequired[int]
    root: NotRequired[str]


class FilesRemoveParams(TypedDict):
    """Canonical wire shape."""

    cluster: str
    path: str
    directory: NotRequired[bool]
    root: NotRequired[str]
    recursive: NotRequired[bool]


class FilesRenameParams(TypedDict):
    """Canonical wire shape."""

    cluster: str
    path: str
    target: str
    root: NotRequired[str]


class FilesTouchParams(TypedDict):
    """Canonical wire shape."""

    cluster: str
    path: str
    exist_ok: NotRequired[bool]
    mode: NotRequired[int]
    root: NotRequired[str]


class ConfigGetParams(TypedDict):
    """Canonical wire shape."""

    key: str


class ConfigSetParams(TypedDict):
    """Canonical wire shape."""

    key: str
    value: Any


class PresetsListParams(TypedDict):
    """Canonical wire shape."""

    pass


class PresetsGetParams(TypedDict):
    """Canonical wire shape."""

    key: str


class PresetsSetParams(TypedDict):
    """Canonical wire shape."""

    key: str
    value: Preset


class PresetsRemoveParams(TypedDict):
    """Canonical wire shape."""

    key: str


class ProjectsListParams(TypedDict):
    """Canonical wire shape."""

    cluster: NotRequired[str]


class ProjectsSetParams(TypedDict):
    """Canonical wire shape."""

    cluster: str
    path: str
    defaults: Defaults
    note: NotRequired[str]


class ProjectsRemoveParams(TypedDict):
    """Canonical wire shape."""

    cluster: str
    path: str


class JobsQueue_WaitParams(TypedDict):
    """Canonical wire shape."""

    cluster: str
    since: NotRequired[str]
    until: NotRequired[str]


class EventsSubscribeParams(TypedDict):
    """Canonical wire shape."""

    cursor: NotRequired[str]


class FilesChmodParams(TypedDict):
    """Canonical wire shape."""

    cluster: str
    path: str
    root: NotRequired[str]
    mode: int


class FilesSymlinkParams(TypedDict):
    """Canonical wire shape."""

    cluster: str
    path: str
    root: NotRequired[str]
    target: str


class FilesResolveParams(TypedDict):
    """Canonical wire shape."""

    cluster: str
    path: str
    root: NotRequired[str]


class FilesRead_ManyParams(TypedDict):
    """Canonical wire shape."""

    cluster: str
    root: NotRequired[str]
    paths: list[str]
    max_bytes: NotRequired[int]


class ConnectionsAuthenticateParams(TypedDict):
    """Canonical wire shape."""

    cluster: str
    code: str


class MolqHelloResultlimits(TypedDict):
    """Canonical wire shape."""

    max_frame_bytes: int
    batch_size: int


class MolqHelloResult(TypedDict):
    """Canonical wire shape."""

    release: str
    registry_id: str
    runtime_instance_id: str
    methods: list[str]
    limits: MolqHelloResultlimits


SchemaDiscoverResult = dict[str, Any]

ClustersListResult = list[ClusterRecord]

ClustersGetResult = ClusterRecord

ClustersRegisterResult = ClusterRecord

ClustersUpdateResult = ClusterRecord

ClustersCloseResult = ClusterRecord


class ClustersRemoveResult(TypedDict):
    """Canonical wire shape."""

    removed: str


class ConnectionsAuthenticateResult(TypedDict):
    """Canonical wire shape."""

    authenticated: bool


class JobsValidateResultapplied(TypedDict):
    """Canonical wire shape."""

    project: str | None
    presets: list[str]


class JobsValidateResult(TypedDict):
    """Canonical wire shape."""

    spec: JobSpec
    cluster_revision: int
    applied: JobsValidateResultapplied


class JobsPreviewResultapplied(TypedDict):
    """Canonical wire shape."""

    project: str | None
    presets: list[str]


class JobsPreviewResult(TypedDict):
    """Canonical wire shape."""

    spec: JobSpec
    cluster_revision: int
    applied: JobsPreviewResultapplied
    script: str


class JobsSubmitResult0(TypedDict):
    """Canonical wire shape."""

    ref: JobRef
    snapshot: JobSnapshot
    cluster_revision: int
    outcome: Literal["accepted"]


class JobsSubmitResult1(TypedDict):
    """Canonical wire shape."""

    array_id: str
    refs: list[JobRef]
    snapshots: list[JobSnapshot]
    cluster_revision: int
    outcome: Literal["accepted"]


JobsSubmitResult = JobsSubmitResult0 | JobsSubmitResult1

JobsGetResult = ObservationResult

JobsGet_ManyResult = ObservationResult

JobsObserveResult = ObservationResult

JobsListResult = ObservationResult

JobsHistoryResult = ObservationResult


class JobsCancelResult(TypedDict):
    """Canonical wire shape."""

    ref: JobRef
    outcome: Literal["accepted", "already_terminal"]


class JobsRequeueResult(TypedDict):
    """Canonical wire shape."""

    ref: JobRef
    outcome: Literal["accepted"]


class JobsCancel_ManyResultresultsItem0(TypedDict):
    """Canonical wire shape."""

    ref: JobRef
    outcome: Literal["accepted", "already_terminal"]


class JobsCancel_ManyResultresultsItem1(TypedDict):
    """Canonical wire shape."""

    ref: JobRef
    error: ErrorData


class JobsCancel_ManyResult(TypedDict):
    """Canonical wire shape."""

    results: list[JobsCancel_ManyResultresultsItem0 | JobsCancel_ManyResultresultsItem1]
    partial_failure: bool


class JobsQueue_WaitResultgroupsItemwait_seconds(TypedDict):
    """Canonical wire shape."""

    median: float
    p90: float
    max: float


class JobsQueue_WaitResultgroupsItem(TypedDict):
    """Canonical wire shape."""

    partition: str | None
    account: str | None
    qos: str | None
    started: int
    wait_seconds: JobsQueue_WaitResultgroupsItemwait_seconds | None
    pending: int
    pending_wait_seconds_max: float | None
    next_estimated_start_at: str | None


class JobsQueue_WaitResult(TypedDict):
    """Canonical wire shape."""

    since: str
    until: str
    account_scope: Literal["current_target_user"]
    observed_at: str
    groups: list[JobsQueue_WaitResultgroupsItem]
    coverage: Coverage


class LogsReadResult(TypedDict):
    """Canonical wire shape."""

    text: str
    next_offset: int
    bytes_read: int


class FilesTransferResult(TypedDict):
    """Canonical wire shape."""

    outcome: Literal["applied"]
    output: str


class FilesResolveResult(TypedDict):
    """Canonical wire shape."""

    path: str


class FilesStatResult0(TypedDict):
    """Canonical wire shape."""

    exists: Literal[False]
    is_symlink: bool


class FilesStatResult1(TypedDict):
    """Canonical wire shape."""

    exists: Literal[True]
    kind: Literal["directory", "file", "other"]
    is_symlink: bool
    mode: int
    uid: int
    gid: int
    size: int
    mtime: int


FilesStatResult = FilesStatResult0 | FilesStatResult1


class FilesListResultentriesItem(TypedDict):
    """Canonical wire shape."""

    name: str
    kind: Literal["directory", "file", "other", "missing"]
    is_symlink: bool
    size: NotRequired[int]
    mtime: NotRequired[int]


class FilesListResult(TypedDict):
    """Canonical wire shape."""

    entries: list[FilesListResultentriesItem]
    next_after: str | None


class FilesReadResult(TypedDict):
    """Canonical wire shape."""

    data: str
    bytes_read: int
    next_offset: int


class FilesRead_ManyResultitemsItem0(TypedDict):
    """Canonical wire shape."""

    path: str
    data: str


class FilesRead_ManyResultitemsItem1(TypedDict):
    """Canonical wire shape."""

    path: str
    error: ErrorData


class FilesRead_ManyResult(TypedDict):
    """Canonical wire shape."""

    items: list[FilesRead_ManyResultitemsItem0 | FilesRead_ManyResultitemsItem1]


class FilesWriteResult(TypedDict):
    """Canonical wire shape."""

    outcome: Literal["applied"]
    bytes_written: int


class FilesMkdirResult(TypedDict):
    """Canonical wire shape."""

    outcome: Literal["applied"]


class FilesRemoveResult(TypedDict):
    """Canonical wire shape."""

    outcome: Literal["applied"]


class FilesRenameResult(TypedDict):
    """Canonical wire shape."""

    outcome: Literal["applied"]


class FilesTouchResult(TypedDict):
    """Canonical wire shape."""

    outcome: Literal["applied"]


class FilesChmodResult(TypedDict):
    """Canonical wire shape."""

    outcome: Literal["applied"]


class FilesSymlinkResult(TypedDict):
    """Canonical wire shape."""

    outcome: Literal["applied"]


class ConfigGetResult(TypedDict):
    """Canonical wire shape."""

    key: str
    value: Any


class ConfigSetResult(TypedDict):
    """Canonical wire shape."""

    key: str
    value: Any


class PresetsListResultItem(TypedDict):
    """Canonical wire shape."""

    key: str
    value: Preset


PresetsListResult = list[PresetsListResultItem]


class PresetsGetResult(TypedDict):
    """Canonical wire shape."""

    key: str
    value: Preset | None


class PresetsSetResult(TypedDict):
    """Canonical wire shape."""

    key: str
    value: Preset


class PresetsRemoveResult(TypedDict):
    """Canonical wire shape."""

    key: str
    removed: bool


class ProjectsListResultItem(TypedDict):
    """Canonical wire shape."""

    cluster: str
    path: str
    defaults: Defaults
    cluster_name: str | None
    note: NotRequired[str]


ProjectsListResult = list[ProjectsListResultItem]


class ProjectsSetResult(TypedDict):
    """Canonical wire shape."""

    cluster: str
    path: str
    defaults: Defaults
    note: NotRequired[str]


class ProjectsRemoveResult(TypedDict):
    """Canonical wire shape."""

    cluster: str
    path: str
    removed: bool


class EventsSubscribeResult(TypedDict):
    """Canonical wire shape."""

    events: list[ObservedChange]
    cursor: str
    resync: bool
