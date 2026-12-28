"""Synchronous handles for runtime-owned usage preferences.

Presets are named request fragments that callers apply explicitly at submit
time. Project bindings give one destination's defaults, usually the account,
to every submission under a target project directory. Both live in the registry
of the serve process and are managed only through public RPC.
"""

from __future__ import annotations

from pathlib import PurePosixPath
from typing import TYPE_CHECKING, Any

from molq.client.codec import given
from molq.domain import Resources, Scheduling

if TYPE_CHECKING:
    from molq.client.objects import Molq
    from molq.protocol import types as wire


def _defaults(
    resources: Resources | None,
    scheduling: Scheduling | None,
    env: dict[str, str] | None,
    cwd: str | None,
) -> dict[str, Any]:
    return given(resources=resources, scheduling=scheduling, env=env, cwd=cwd)


class Presets:
    """RPC-only access to named request fragments.

    Args:
        molq (Molq): Client used for preset operations.
    """

    def __init__(self, molq: Molq):
        self.molq = molq

    def list(self) -> wire.PresetsListResult:
        """List presets in name order.

        Returns:
            list[dict]: ``{"key": name, "value": preset}`` entries.

        Raises:
            MolqError: The RPC fails.
        """
        return self.molq.rpc("presets.list")

    def get(self, name: str) -> dict | None:
        """Read one preset.

        Args:
            name (str): Preset name.

        Returns:
            dict | None: The stored preset, or None when it does not exist.

        Raises:
            MolqError: The RPC fails.
        """
        result = self.molq.rpc("presets.get", key=name)
        return result["value"]

    def set(
        self,
        name: str,
        *,
        resources: Resources | None = None,
        scheduling: Scheduling | None = None,
        env: dict[str, str] | None = None,
        cwd: str | None = None,
        note: str | None = None,
        cluster: str | None = None,
    ) -> wire.PresetsSetResult:
        """Create or replace one preset.

        Args:
            name (str): Preset name.
            resources (Resources | None): Resource fields the preset contributes.
            scheduling (Scheduling | None): Scheduling fields; arrays are not
                allowed in a preset.
            env (dict[str, str] | None): Environment variables to add.
            cwd (str | None): Working directory default.
            note (str | None): Why this preset exists, for later readers.
            cluster (str | None): Limit the preset to one Cluster name or ID;
                the runtime stores the stable ID.

        Returns:
            dict: ``{"key": name, "value": preset}`` as stored.

        Raises:
            MolqError: The preset is invalid, the Cluster is unknown, or the
                RPC fails with a possibly unknown outcome.

        Example:
            mq.presets.set(
                "lammps-gpu",
                scheduling=Scheduling(partition="gpu"),
                note="LAMMPS KOKKOS build is 3x faster on one A100",
                cluster="hpc",
            )
        """
        value = {
            **_defaults(resources, scheduling, env, cwd),
            **given(note=note, cluster=cluster),
        }
        return self.molq.rpc("presets.set", key=name, value=value)

    def remove(self, name: str) -> wire.PresetsRemoveResult:
        """Delete one preset.

        Args:
            name (str): Preset name.

        Returns:
            dict: ``{"key": name, "removed": bool}``.

        Raises:
            MolqError: The RPC fails.
        """
        return self.molq.rpc("presets.remove", key=name)


class Projects:
    """RPC-only access to one destination's project bindings.

    Args:
        molq (Molq): Client used for binding operations.
        cluster (str): Cluster name or ID.
    """

    def __init__(self, molq: Molq, cluster: str):
        self.molq, self.cluster = molq, cluster

    def list(self) -> wire.ProjectsListResult:
        """List this destination's bindings in path order.

        Returns:
            list[dict]: Bindings with cluster, cluster_name, path, defaults and
                optional note.

        Raises:
            MolqError: The Cluster is unknown or the RPC fails.
        """
        return self.molq.rpc("projects.list", cluster=self.cluster)

    def set(
        self,
        path: str | PurePosixPath,
        *,
        resources: Resources | None = None,
        scheduling: Scheduling | None = None,
        env: dict[str, str] | None = None,
        cwd: str | None = None,
        note: str | None = None,
    ) -> wire.ProjectsSetResult:
        """Bind defaults to submissions under one target project directory.

        Args:
            path (str | PurePosixPath): Absolute target project path. The nearest
                bound ancestor of a submission's resolved project root applies.
            resources (Resources | None): Resource defaults.
            scheduling (Scheduling | None): Scheduling defaults, usually account.
            env (dict[str, str] | None): Environment variables to add.
            cwd (str | None): Working directory default.
            note (str | None): Why this binding exists, for later readers.

        Returns:
            dict: The stored binding with cluster and path.

        Raises:
            MolqError: The path or defaults are invalid, the Cluster is unknown,
                or the RPC fails with a possibly unknown outcome.

        Example:
            hpc.projects.set("/home/me/proj", scheduling=Scheduling(account="chem"))
        """
        return self.molq.rpc(
            "projects.set",
            cluster=self.cluster,
            path=str(path),
            defaults=_defaults(resources, scheduling, env, cwd),
            **given(note=note),
        )

    def remove(self, path: str | PurePosixPath) -> wire.ProjectsRemoveResult:
        """Delete one binding.

        Args:
            path (str | PurePosixPath): The bound target project path.

        Returns:
            dict: ``{"cluster", "path", "removed": bool}``.

        Raises:
            MolqError: The RPC fails with a possibly unknown outcome.
        """
        return self.molq.rpc("projects.remove", cluster=self.cluster, path=str(path))
