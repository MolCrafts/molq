---
name: molq-verify
description: Runs every molq gate from AGENTS.md before a push or pull request and fixes each failure at its cause. Use when a change is ready to push, before opening a pull request, or when CI reports a failure.
---

# molq-verify

Every check in AGENTS.md `## Build and gates` is required; none is optional
and none is skipped. CI (`.github/ci.toml`) also builds the
manual. The rules a failure points at live in AGENTS.md `## Design
preferences`.

## Steps

1. **Sync and regenerate.** Run `uv sync --extra dev`, then
   `uv run python tools/build_contract.py` and
   `uv run python tools/generate_clients.py`.
2. **Lint and format every file.** `uvx pre-commit run --all-files`.
3. **Run every task.** `tools/ci.sh` is the one definition of the checks:

   ```bash
   tools/ci.sh contract docs go race package python typescript
   ```

   Name one task to repeat only that. `contract` reports generated drift and
   runs ty; on drift, change the source (`tools/build_contract.py` and the
   `tools/contract_*.py` it reads, `src/molq/client/objects.py`,
   `src/molq/client/jobs.py`, `src/molq/client/preferences.py`) and regenerate;
   never edit a generated file (see the `molq-contract` skill). Tasks that use
   `.venv`, `node_modules` or `src/molq/_bin` must not run at the same time.
4. **Fix causes, not gates.** Do not skip a hook, lower the coverage floor,
   add an ignore or edit generated code to get green.

## Done when

- Every command in AGENTS.md `## Build and gates` exits 0 in one run.
- `git status` shows no unintended generated changes.
