"""Immutable client value constructors; no rendering or lifecycle logic."""

from __future__ import annotations

from collections.abc import Mapping
from collections.abc import Sequence as Arguments
from dataclasses import dataclass, fields, is_dataclass
from pathlib import PurePath
from typing import TYPE_CHECKING, Any

from molq.errors import MolqError

if TYPE_CHECKING:
    from molq.environment import Environment


def wire_value(value: Any, name: str = "value") -> Any:
    """Convert a request value, with everything inside it, to JSON values.

    Args:
        value: JSON values, value constructors and paths, nested in any way.
        name: How an error names this value.

    Returns:
        Any: The JSON value. A field of a value constructor that is None is left
            out; None in a mapping stays, and the runtime decides about it.

    Raises:
        MolqError: Something inside is none of these; ``field`` says where.
    """
    if value is None or isinstance(value, (str, bool, int, float)):
        return value
    if isinstance(value, PurePath):
        return value.as_posix()
    if is_dataclass(value) and not isinstance(value, type):
        given = {field.name: getattr(value, field.name) for field in fields(value)}
        return {
            key: wire_value(item, f"{name}.{key}")
            for key, item in given.items()
            if item is not None
        }
    if isinstance(value, Mapping):
        for key in value:
            if not isinstance(key, str):
                raise MolqError("INVALID_INPUT", "Names must be strings", field=name)
        return {key: wire_value(item, f"{name}.{key}") for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [wire_value(item, f"{name}[{i}]") for i, item in enumerate(value)]
    raise MolqError(
        "INVALID_INPUT",
        "This value has no JSON form",
        field=name,
        type=type(value).__name__,
    )


def _arguments(argv: Any) -> list[Any]:
    # list("echo hi") would make every letter an argument.
    if isinstance(argv, (str, bytes)):
        raise MolqError(
            "INVALID_INPUT",
            "Expected a list of arguments; use ExecutionUnit.shell for a command line",
        )
    return list(argv)


def _wrapped(environment: Environment, command: list[Any]) -> list[Any]:
    # An environment sees strings. The paths go back in after that, because a
    # path knows its cluster and submission checks that.
    spelled = wire_value(command, "argv")
    argv = list(environment.wrap(spelled))
    for start in range(len(argv) - len(spelled), -1, -1):
        if argv[start : start + len(spelled)] == spelled:
            return [*argv[:start], *command, *argv[start + len(spelled) :]]
    return argv


class Value:
    """Project immutable value fields into protocol JSON."""

    def to_wire(self) -> dict[str, Any]:
        """Return fields without defaults merging or semantic interpretation.

        Returns:
            dict[str, Any]: JSON-shaped fields with None fields omitted and tuples
                converted to arrays. Validation remains a runtime operation.
        """
        return wire_value(self, type(self).__name__)


@dataclass(frozen=True)
class Accelerator(Value):
    """A formal allocation resource quantity, with explicit scope.

    Args:
        kind (str): "gpu" or "nvidia_mps"; no automatic resource fallback.
        quantity (int): Positive resource quantity in the declared scope.
        scope (str): "per_node" or "total".
        model (str | None): Exact native model selector, if specified.
    """

    kind: str
    quantity: int
    scope: str = "per_node"
    model: str | None = None


@dataclass(frozen=True)
class Resources(Value):
    """Allocation budget; omitted fields are resolved by the runtime.

    Args:
        nodes (int | None): Positive allocation node count.
        tasks (int | None): Positive total task budget.
        cpus_per_task (int | None): Positive CPU budget per task.
        memory_bytes (str | None): Positive per-node bytes as a decimal string.
        time_limit_seconds (int | None): Positive allocation time limit in seconds.
        accelerators (tuple[Accelerator, ...] | None): Explicit accelerator requests.
    """

    nodes: int | None = None
    tasks: int | None = None
    cpus_per_task: int | None = None
    memory_bytes: str | None = None
    time_limit_seconds: int | None = None
    accelerators: tuple[Accelerator, ...] | None = None


@dataclass(frozen=True)
class JobArray(Value):
    """Indices and optional concurrency limit for a native Slurm job array.

    Args:
        indices (tuple[int, ...]): One to 64 unique nonnegative indices.
        max_concurrent (int | None): Maximum simultaneously running elements.
    """

    indices: tuple[int, ...]
    max_concurrent: int | None = None


@dataclass(frozen=True)
class Scheduling(Value):
    """Scheduling intent, independent of execution content.

    Args:
        name (str | None): Native allocation name.
        comment (str | None): Native allocation comment.
        partition (str | None): Exact native partition selector.
        account (str | None): Native billing account.
        qos (str | None): Native quality-of-service selector.
        reservation (str | None): Native reservation selector.
        priority (int | None): Nonnegative; higher goes first, 0 when not given.
            It orders the jobs that wait in molq for a budget or a machine and
            those that wait for a Shell capacity, and is passed on as the native
            priority of a batch scheduler, whose site limits its range.
        exclusive (bool | None): Whether to request exclusive allocation.
        dependencies (tuple[dict[str, Any], ...] | None): Each dependency supplies
            a registry-qualified ref and an explicit condition: after,
            after_success, after_failure or after_started.
        array (JobArray | None): Optional native Slurm array.
        requeue (bool | None): Opt into Slurm native requeue policy.
    """

    name: str | None = None
    comment: str | None = None
    partition: str | None = None
    account: str | None = None
    qos: str | None = None
    reservation: str | None = None
    priority: int | None = None
    exclusive: bool | None = None
    dependencies: tuple[dict[str, Any], ...] | None = None
    array: JobArray | None = None
    requeue: bool | None = None


@dataclass(frozen=True)
class Launch(Value):
    """Direct or explicitly configured MPI launch intent.

    Args:
        kind (str): "direct" or "mpi".
        ranks (int | None): Positive MPI rank count when requested.
        threads (int | None): Positive thread count per launched process.
    """

    kind: str = "direct"
    ranks: int | None = None
    threads: int | None = None


@dataclass(frozen=True)
class ExecutionUnit(Value):
    """One allocation-internal command and optional placement.

    Args:
        id (str): Unique unit identifier referenced by the execution plan.
        command (dict[str, Any]): Canonical argv, shell or script command value.
        env (dict[str, str] | None): Unit environment additions or overrides.
        cwd (str | PurePath | None): Target working directory for this unit.
        stdout (str | None): Explicit target stdout path.
        stderr (str | None): Explicit target stderr path.
        launch (Launch | None): Direct or MPI process launch request.
        placement (dict[str, int] | None): Explicit tasks/cpus_per_task budget
            within the allocation.
    """

    id: str
    command: dict[str, Any]
    env: dict[str, str] | None = None
    cwd: str | PurePath | None = None
    stdout: str | None = None
    stderr: str | None = None
    launch: Launch | None = None
    placement: dict[str, int] | None = None

    @classmethod
    def argv(
        cls,
        id: str,
        argv: Arguments[str | PurePath],
        *,
        environment: Environment | None = None,
        **kwargs: Any,
    ) -> ExecutionUnit:
        """Construct a command without shell interpretation.

        Args:
            id (str): Unique unit identifier.
            argv: Executable and its literal argument vector; a path is sent
                as it is written on its host.
            environment: Optional prepared environment for this command.
            **kwargs (Any): Additional ExecutionUnit constructor fields.

        Returns:
            ExecutionUnit: An argv command holding a copy of the argument list.

        Raises:
            MolqError: ``argv`` is one string and not a list of arguments.
            TypeError: Additional fields do not match the constructor signature.
        """
        command = _arguments(argv)
        if environment is not None:
            command = _wrapped(environment, command)
        return cls(id, {"kind": "argv", "argv": command}, **kwargs)

    @classmethod
    def shell(cls, id: str, command: str, **kwargs: Any) -> ExecutionUnit:
        """Construct explicit shell content, interpreted only on the target.

        Args:
            id (str): Unique unit identifier.
            command (str): Shell command text to run on the target.
            **kwargs (Any): Additional ExecutionUnit constructor fields.

        Returns:
            ExecutionUnit: An explicitly requested shell command.

        Raises:
            TypeError: Additional fields do not match the constructor signature.
        """
        return cls(id, {"kind": "shell", "command": command}, **kwargs)

    @classmethod
    def script(cls, id: str, text: str, **kwargs: Any) -> ExecutionUnit:
        """Construct inline payload script content.

        Args:
            id (str): Unique unit identifier.
            text (str): Script payload rendered into the native submission.
            **kwargs (Any): Additional ExecutionUnit constructor fields.

        Returns:
            ExecutionUnit: An inline script command.

        Raises:
            TypeError: Additional fields do not match the constructor signature.
        """
        return cls(id, {"kind": "script", "text": text}, **kwargs)


@dataclass(frozen=True)
class UnitRef(Value):
    """Reference one execution unit in a compositional plan.

    Args:
        ref (str): Identifier of a unit in the execution's units tuple.
        kind (str): Wire discriminator; must remain "unit".
    """

    ref: str
    kind: str = "unit"


@dataclass(frozen=True)
class Sequence(Value):
    """Run child plans in order, stopping on failure.

    Args:
        children (tuple[Any, ...]): Nonempty sequence of UnitRef, Sequence,
            Parallel or equivalent wire plan dictionaries.
        kind (str): Wire discriminator; must remain "sequence".
    """

    children: tuple[Any, ...]
    kind: str = "sequence"


@dataclass(frozen=True)
class Parallel(Value):
    """Run child plans concurrently, awaiting all started children.

    Args:
        children (tuple[Any, ...]): Nonempty sequence of UnitRef, Sequence,
            Parallel or equivalent wire plan dictionaries.
        kind (str): Wire discriminator; must remain "parallel".
    """

    children: tuple[Any, ...]
    kind: str = "parallel"


@dataclass(frozen=True)
class GPUWatchdog(Value):
    """Sample GPU utilization beside the plan and judge sustained idleness.

    The sampler runs inside the allocation script on the batch node and ends
    with the plan. It writes the ``gpu`` sample table and the ``watchdog``
    verdict to the run directory; read them with ``job.logs(stream="gpu")``
    and ``job.logs(stream="watchdog")``. If sampling fails the verdict says
    ``unavailable`` and the job keeps running. Omitted fields take the runtime
    defaults that preview shows.

    Args:
        interval_seconds (int | None): Seconds between samples; default 30.
        grace_seconds (int | None): Startup seconds never judged idle; default 600.
        idle_below_percent (int | None): A sample is idle when every GPU is
            below this utilization; default 5.
        idle_seconds (int | None): Sustained idle seconds before the judgement,
            at least interval_seconds; default 1800.
        action (str | None): "record" (default) only records the judgement;
            "terminate" also stops the job; it requires a gpu accelerator
            request and is not allowed with nvidia_mps.
    """

    interval_seconds: int | None = None
    grace_seconds: int | None = None
    idle_below_percent: int | None = None
    idle_seconds: int | None = None
    action: str | None = None


@dataclass(frozen=True)
class Watchdog(Value):
    """Allocation-internal monitors; single-node allocations only.

    Slurm requires an explicit ``Resources(nodes=1)``.

    Args:
        gpu (GPUWatchdog): GPU utilization sampling and idle judgement.
    """

    gpu: GPUWatchdog


@dataclass(frozen=True)
class Mount(Value):
    """A file or directory that is copied to the machine of one job.

    Args:
        source (str): Absolute path where ``molq serve`` runs.
        target (str): Absolute path on the machine. Changes there stay there.
    """

    source: str | PurePath
    target: str | PurePath


@dataclass(frozen=True)
class Container(Value):
    """A machine of its own for one job, in an image the job names.

    Args:
        image (str): Image name as the cluster's lifecycle program reads it.
        mounts (tuple[Mount, ...] | None): Copied before the job runs.

    Only a cluster with a ``lifecycle`` accepts it. What the job writes into its
    run directory is copied back to the same path where ``molq serve`` runs.
    """

    image: str
    mounts: tuple[Mount, ...] | None = None


@dataclass(frozen=True)
class Execution(Value):
    """One or more units with an optional compositional plan.

    Args:
        units (tuple[ExecutionUnit, ...]): Nonempty tuple of uniquely named units.
        plan (UnitRef | Sequence | Parallel | None): Plan referencing every unit
            exactly once; required when more than one unit is supplied.
        env (dict[str, str] | None): Execution-wide environment additions.
        cwd (str | PurePath | None): Execution-wide target working directory.
        watchdog (Watchdog | None): Monitors that run beside the plan.
        container (Container | None): A machine of its own, in this image.
    """

    units: tuple[ExecutionUnit, ...]
    plan: UnitRef | Sequence | Parallel | None = None
    env: dict[str, str] | None = None
    cwd: str | PurePath | None = None
    watchdog: Watchdog | None = None
    container: Container | None = None


@dataclass(frozen=True)
class JobSpec(Value):
    """Orthogonal allocation, scheduling and execution request values.

    Args:
        execution (Execution): Allocation-internal commands and composition.
        resources (Resources | None): Explicit allocation budget, if supplied.
        scheduling (Scheduling | None): Explicit native scheduling intent.

    Constructors do not validate native representation, scheduling resources or
    permissions. Use a cluster's validate or preview method before submission
    when representation validation is required.
    """

    execution: Execution
    resources: Resources | None = None
    scheduling: Scheduling | None = None

    @classmethod
    def argv(
        cls,
        argv: Arguments[str | PurePath],
        *,
        resources: Resources | None = None,
        scheduling: Scheduling | None = None,
        environment: Environment | None = None,
        watchdog: Watchdog | None = None,
    ) -> JobSpec:
        """Construct a specification for one literal argument-vector command.

        Args:
            argv: Executable and its literal arguments, copied into the single
                execution unit; a path is sent as it is written on its host.
            resources (Resources | None): Optional allocation budget.
            scheduling (Scheduling | None): Optional queue placement intent.
            environment: Optional prepared environment for this command.
            watchdog (Watchdog | None): Optional monitors beside the command.

        Returns:
            JobSpec: A single-unit request without validation or defaults merging.

        Raises:
            MolqError: ``argv`` is one string and not a list of arguments.
        """
        return cls(
            execution=Execution(
                (ExecutionUnit.argv("main", argv, environment=environment),),
                watchdog=watchdog,
            ),
            resources=resources,
            scheduling=scheduling,
        )
