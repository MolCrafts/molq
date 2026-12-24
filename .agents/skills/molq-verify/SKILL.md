---
name: molq-verify
description: Runs every molq gate from AGENTS.md before a push or pull request and fixes each failure at its cause. Use when a change is ready to push, before opening a pull request, or when CI reports a failure.
---

# molq-verify

Every check in AGENTS.md `## Build and gates` is required; none is optional
and none is skipped. CI (`.github/workflows/test.yml`) also builds the
manual. The rules a failure points at live in AGENTS.md `## Design
preferences`.

## Steps

1. **Sync and regenerate.** Run `uv sync --extra dev`, then
   `uv run python tools/build_contract.py` and
   `uv run python tools/generate_clients.py`.
2. **Run the TypeScript SDK.** `npm --prefix sdk/typescript ci`, then
   `npm --prefix sdk/typescript test`.
3. **Check for generated drift.** `uv run python tools/check_generated.py`.
   On drift, change the source (`tools/build_contract.py`,
   `src/molq/client/objects.py`, `src/molq/client/jobs.py`) and regenerate;
   never edit a generated file (see the `molq-contract` skill).
4. **Lint, format and type-check.**

   ```bash
   uv run ruff check src tests
   uv run ruff format --check src tests
   uv run ty check src/
   ```

5. **Run the tests.** `CGO_ENABLED=0 go test ./...`, then
   `uv run pytest --cov=molq --cov-report=xml` (see the `molq-test` skill for
   building the serve binary first).
6. **Build the distribution.** `uv run python -m build`; the wheel compiles
   the current platform binary.
7. **Build the manual.** `uv sync --extra docs`, then
   `uv run --extra docs zensical build --strict`.
8. **Fix causes, not gates.** Do not skip a hook, lower the coverage floor,
   add an ignore or edit generated code to get green.

## Done when

- Every command in AGENTS.md `## Build and gates` exits 0 in one run.
- `zensical build --strict` passes.
- `git status` shows no unintended generated changes.
