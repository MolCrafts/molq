"""Locate the serve executable. Configuration selects it; the environment does not."""

from __future__ import annotations

import json
import re
import subprocess
import sys
from importlib.resources import files
from pathlib import Path
from typing import Any

from molq.errors import MolqError

# A field of this name in block or flow YAML, but not in a comment.
_EXECUTABLE = re.compile(r"^[^#\n]*\bexecutable[\"']?\s*:", re.MULTILINE)


def _configuration(path: Path) -> Any:
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as error:
        raise MolqError(
            "INVALID_INPUT",
            "Cannot read configuration file",
            path=str(path),
            detail=str(error),
        ) from error
    if path.suffix in (".yaml", ".yml"):
        # The binary reads the rest of the file itself, and which binary to start
        # is all this module needs from it. Python has no YAML parser of its own.
        if _EXECUTABLE.search(text):
            raise MolqError(
                "INVALID_INPUT",
                "client.executable is read from a JSON configuration file only",
                path=str(path),
            )
        return {}
    try:
        return json.loads(text)
    except ValueError as error:
        raise MolqError(
            "INVALID_INPUT", "The configuration file is not JSON", path=str(path)
        ) from error


def _configured(path: Path) -> str | None:
    data = _configuration(path)
    if not isinstance(data, dict) or not isinstance(data.get("client", {}), dict):
        raise MolqError(
            "INVALID_INPUT", "Client configuration must be an object", path=str(path)
        )
    client = data.get("client", {})
    if "executable" not in client:
        return None
    chosen = client["executable"]
    if not isinstance(chosen, str) or not chosen:
        raise MolqError(
            "INVALID_INPUT",
            "Client executable must be a nonempty path",
            path=str(path),
        )
    return str(Path(chosen).expanduser())


def executable(config: Path | str | None = None) -> str:
    """Return the molq binary that the configuration file in use names, or molq's own.

    Args:
        config: The file; None is the default file, which may be missing.
            Only a JSON file can have client.executable.
    """
    if config is not None:
        return _configured(Path(config).expanduser()) or bundled()
    default = Path.home() / ".molcrafts" / "molq" / "config.json"
    return (_configured(default) if default.exists() else None) or bundled()


def bundled() -> str:
    """Return the binary of this package, or the one built in its source tree."""
    here = Path(__file__).resolve()
    for parent in here.parents:
        if (parent / "go.mod").is_file() and (parent / "bin" / "molq").is_file():
            return str(parent / "bin" / "molq")
    packaged = files("molq").joinpath(
        "_bin", "molq.exe" if sys.platform == "win32" else "molq"
    )
    if packaged.is_file():
        return str(packaged)
    raise MolqError("RUNTIME_UNAVAILABLE", "molq serve executable is not built")


def serve_command(config: Path | str | None, registry: Path | str | None) -> list[str]:
    """Return the command line of one temporary stdio serve process."""
    command = [executable(config), "serve", "--stdio"]
    for option, path in (("--config", config), ("--registry", registry)):
        if path is not None:
            command += [option, str(Path(path).expanduser())]
    return command


def own_process_group() -> dict[str, Any]:
    """Return the Popen options that keep Ctrl-C away from the serve process.

    It is a signal for this client. The serve process ends when its input does,
    after the operation it is working on.
    """
    if sys.platform == "win32":
        return {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP}
    return {"process_group": 0}
