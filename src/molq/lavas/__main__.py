"""``molq-scheduler-lavas``: started by molq serve, speaks JSON-RPC on stdio.

``molq-scheduler-lavas --check --config FILE`` instead runs one read-only
``/api_keys/verify`` call and prints ``{"username", "valid"}``. FILE is a molq
cluster definition (its ``external.config`` is used) or a bare Lavas config.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from molq.errors import MolqError
from molq.lavas.plugin import LavasPlugin
from molq.scheduler_plugin import serve_stdio


def check(path: str) -> int:
    """Verify the API key named by the config; never print the key."""
    try:
        document = json.loads(Path(path).read_text())
        if isinstance(document, dict) and isinstance(document.get("external"), dict):
            document = document["external"].get("config", {})
        result = LavasPlugin(document).check()
    except (OSError, ValueError) as error:
        print(json.dumps({"error": {"kind": "INVALID_INPUT", "message": str(error)}}))
        return 2
    except MolqError as error:
        print(json.dumps({"error": error.to_wire()}))
        return 4
    print(json.dumps(result))
    return 0 if result["valid"] else 7


def main() -> None:
    """Serve the Lavas plugin until molq closes stdin, or run ``--check``."""
    if len(sys.argv) > 1:
        parser = argparse.ArgumentParser(prog="molq-scheduler-lavas")
        parser.add_argument("--check", action="store_true", required=True)
        parser.add_argument("--config", required=True)
        args = parser.parse_args()
        raise SystemExit(check(args.config))
    serve_stdio(LavasPlugin)


if __name__ == "__main__":
    main()
