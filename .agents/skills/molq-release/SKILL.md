---
name: molq-release
description: Prepares and tags a molq release following RELEASING.md, from version bump to the v* tag that triggers PyPI publishing. Use when cutting a new molq version or checking whether a release is ready to tag.
---

# molq-release

`RELEASING.md` owns the release procedure; `.github/workflows/release.yml`
publishes on a `v*` tag after reusable CI and a tag/version match. A master
push alone publishes nothing, and TypeScript publishing is a separate
explicit release.

## Steps

1. **Bump every version together.** `version` in `pyproject.toml`,
   `__version__` in `src/molq/__init__.py`, the binary version in
   `cmd/molq/main.go`, the protocol `release` in `tools/build_contract.py`,
   the expected version in `tools/check_wheel.py`, and
   `sdk/typescript/package.json` plus `sdk/typescript/package-lock.json`.
2. **Regenerate the contract and client types.**
   `uv run python tools/build_contract.py` and
   `uv run python tools/generate_clients.py`.
3. **Run the gates.** Follow the `molq-verify` skill.
4. **Build and check the wheels.**

   ```bash
   python -m pip install build twine
   python tools/build_wheels.py --sdist
   python -m twine check --strict dist/*
   ```

   Install one wheel into a clean environment and run
   `tools/check_wheel.py` outside the checkout; check `npm pack --dry-run`
   in `sdk/typescript`.
5. **Confirm CI and evidence.** Linux/macOS and Windows control-plane CI are
   green; native Scheduler mapping limits and real live-cluster evidence are
   documented.
6. **Tag after validation.** Push `v<version>` matching `pyproject.toml`;
   the release workflow builds and publishes to PyPI.

## Done when

- All version locations agree and `tools/check_generated.py` passes.
- The wheel check passes outside the checkout.
- The `v<version>` tag is pushed and the release workflow is green.
