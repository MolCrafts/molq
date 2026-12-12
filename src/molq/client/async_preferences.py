"""Generated async OOP projection; edit preferences.py and regenerate."""

from __future__ import annotations

import builtins
from pathlib import PurePosixPath
from typing import TYPE_CHECKING, Any

from molq.domain import Resources, Scheduling

if TYPE_CHECKING:
    from molq.client.async_objects import AsyncMolq


def _defaults(
    resources: Resources | None,
    scheduling: Scheduling | None,
    env: dict[str, str] | None,
    cwd: str | None,
) -> dict[str, Any]:
    fragment: dict[str, Any] = {}
    if resources is not None:
        fragment["resources"] = resources.to_wire()
    if scheduling is not None:
        fragment["scheduling"] = scheduling.to_wire()
    if env is not None:
        fragment["env"] = dict(env)
    if cwd is not None:
        fragment["cwd"] = cwd
    return fragment


class AsyncPresets:
    """RPC-only access to named request fragments.

    Args:
        molq (AsyncMolq): Client used for preset operations.
    """

    def __init__(self, molq: AsyncMolq):
        self.molq = molq

    async def list(self) -> builtins.list[dict]:
        """List presets in name order.

        Returns:
            list[dict]: ``{"key": name, "value": preset}`` entries.

        Raises:
            MolqError: No configuration file is in use or the RPC fails.
        """
        return await self.molq.rpc("presets.list")

    async def get(self, name: str) -> dict | None:
        """Read one preset.

        Args:
            name (str): Preset name.

        Returns:
            dict | None: The stored preset, or None when it does not exist.

        Raises:
            MolqError: No configuration file is in use or the RPC fails.
        """
        result = await self.molq.rpc("presets.get", key=name)
        return result["value"]

    async def set(
        self,
        name: str,
        *,
        resources: Resources | None = None,
        scheduling: Scheduling | None = None,
        env: dict[str, str] | None = None,
        cwd: str | None = None,
        note: str | None = None,
        cluster: str | None = None,
    ) -> dict:
        """Create or replace one preset.

        Args:
            name (str): Preset name.
            resources (Resources | None): Resource fields the preset contributes.
            scheduling (Scheduling | None): Scheduling fields; arrays are not
                allowed in a preset.
            env (dict[str, str] | None): Environment variables to add.
            cwd (str | None): Working directory default.
            note (str | None): Why this preset exists, for later readers.
            cluster (str | None): Limit the preset to one AsyncCluster name or ID;
                the runtime stores the stable ID.

        Returns:
            dict: ``{"key": name, "value": preset}`` as stored.

        Raises:
            MolqError: The preset is invalid, the AsyncCluster is unknown, or the
                RPC fails with a possibly unknown outcome.

        Example:
            mq.presets.set(
                "lammps-gpu",
                scheduling=Scheduling(partition="gpu"),
                note="LAMMPS KOKKOS build is 3x faster on one A100",
                cluster="hpc",
            )
        """
        value = _defaults(resources, scheduling, env, cwd)
        if note is not None:
            value["note"] = note
        if cluster is not None:
            value["cluster"] = cluster
        return await self.molq.rpc("presets.set", key=name, value=value)

    async def remove(self, name: str) -> dict:
        """Delete one preset.

        Args:
            name (str): Preset name.

        Returns:
            dict: ``{"key": name, "removed": bool}``.

        Raises:
            MolqError: No configuration file is in use or the RPC fails.
        """
        return await self.molq.rpc("presets.remove", key=name)


class AsyncProjects:
    """RPC-only access to one destination's project bindings.

    Args:
        molq (AsyncMolq): Client used for binding operations.
        cluster (str): AsyncCluster name or ID.
    """

    def __init__(self, molq: AsyncMolq, cluster: str):
        self.molq, self.cluster = (molq, cluster)

    async def list(self) -> builtins.list[dict]:
        """List this destination's bindings in path order.

        Returns:
            list[dict]: Bindings with cluster, cluster_name, path, defaults and
                optional note.

        Raises:
            MolqError: The AsyncCluster is unknown or the RPC fails.
        """
        return await self.molq.rpc("projects.list", cluster=self.cluster)

    async def set(
        self,
        path: str | PurePosixPath,
        *,
        resources: Resources | None = None,
        scheduling: Scheduling | None = None,
        env: dict[str, str] | None = None,
        cwd: str | None = None,
        note: str | None = None,
    ) -> dict:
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
            MolqError: The path or defaults are invalid, the AsyncCluster is unknown,
                or the RPC fails with a possibly unknown outcome.

        Example:
            hpc.projects.set("/home/me/proj", scheduling=Scheduling(account="chem"))
        """
        return await self.molq.rpc(
            "projects.set",
            cluster=self.cluster,
            path=str(path),
            defaults=_defaults(resources, scheduling, env, cwd),
            note=note,
        )

    async def remove(self, path: str | PurePosixPath) -> dict:
        """Delete one binding.

        Args:
            path (str | PurePosixPath): The bound target project path.

        Returns:
            dict: ``{"cluster", "path", "removed": bool}``.

        Raises:
            MolqError: The RPC fails with a possibly unknown outcome.
        """
        return await self.molq.rpc(
            "projects.remove", cluster=self.cluster, path=str(path)
        )
