"""``molq-image``: the client-side image hook from the command line.

molq's ``molq`` binary schedules jobs; image preparation is a client-side
hook (:mod:`molq.image`) run by an installed preparer. This command exposes
that hook so callers outside Python (for example agent plugins) use it without
naming any backend in their own code::

    molq-image plan    --preparer NAME --profile JSON|@FILE [--target CLUSTER] [--lock JSON|@FILE]
    molq-image prepare --preparer NAME --profile JSON|@FILE [--target CLUSTER] [--lock JSON|@FILE]
    molq-image resolve --preparer NAME --reference REPO:TAG [--target CLUSTER]
    molq-image list

Each call prints one JSON object: ``{"result": {...}}`` or ``{"error": {...}}``
(the error's wire form), and exits 0 or 1.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from molq.errors import MolqError
from molq.image import (
    ImageRequest,
    available_preparers,
    plan_image,
    prepare_image,
    resolve_image,
)


def _json(value: str | None, flag: str) -> Any:
    if value is None:
        return None
    text = Path(value[1:]).read_text() if value.startswith("@") else value
    try:
        return json.loads(text)
    except json.JSONDecodeError as error:
        raise MolqError("INVALID_INPUT", f"{flag} is not JSON: {error}") from None


def _request(args: argparse.Namespace) -> ImageRequest:
    profile = _json(args.profile, "--profile")
    if not isinstance(profile, dict):
        raise MolqError("INVALID_INPUT", "--profile must be a JSON object")
    lock = _json(args.lock, "--lock")
    if lock is not None and not isinstance(lock, dict):
        raise MolqError("INVALID_INPUT", "--lock must be a JSON object")
    return ImageRequest(
        profile=profile, platform=args.platform, target=args.target, lock=lock
    )


def run(argv: list[str]) -> dict[str, Any]:
    """Run one command and return its JSON result (raises MolqError)."""
    parser = argparse.ArgumentParser(prog="molq-image")
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("plan", "prepare"):
        command = sub.add_parser(name)
        command.add_argument("--preparer", required=True)
        command.add_argument("--profile", required=True)
        command.add_argument("--target")
        command.add_argument("--lock")
        command.add_argument("--platform", default="linux/amd64")
    resolve = sub.add_parser("resolve")
    resolve.add_argument("--preparer", required=True)
    resolve.add_argument("--reference", required=True)
    resolve.add_argument("--target")
    sub.add_parser("list")
    args = parser.parse_args(argv)
    if args.command == "list":
        return {"preparers": available_preparers()}
    if args.command == "plan":
        return {"details": dict(plan_image(_request(args), args.preparer).details)}
    if args.command == "prepare":
        image = prepare_image(_request(args), args.preparer)
        return {"reference": image.reference, "details": dict(image.details)}
    image = resolve_image(args.reference, args.preparer, args.target)
    return {"reference": image.reference, "details": dict(image.details)}


def main(argv: list[str] | None = None) -> None:
    """Console entry point."""
    try:
        result = run(sys.argv[1:] if argv is None else argv)
    except MolqError as error:
        print(json.dumps({"error": error.to_wire()}, default=str))
        raise SystemExit(1) from None
    print(json.dumps({"result": result}, default=str))


if __name__ == "__main__":
    main()
