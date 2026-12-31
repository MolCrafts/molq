---
name: molq-contract
description: Changes the molq RPC schema or the Python client projection at its source and regenerates every checked-in projection. Use when adding or changing an RPC method, a request or result shape, or a public method on the Python OOP handles.
---

# molq-contract

The RPC contract has one source and several generated projections: Python
DTOs, the async client and the TypeScript types. AGENTS.md
`### Public model and wire contract` owns the rules (generated code is never
edited, no protocol version, no backward compatibility); `CONTRIBUTING.md`
describes the order.

## Steps

1. **Edit the source only.** Requests live in `tools/build_contract.py`, answers
   and error kinds with their exit codes in `tools/contract_results.py`, and what
   programs of a site print in `tools/contract_programs.py`. The Python projection
   lives in `src/molq/client/objects.py`, `src/molq/client/jobs.py` and
   `src/molq/client/preferences.py`. Never edit
   `src/molq/protocol/contract.json`, `protocol/contract.json`,
   `src/molq/protocol/types.py`, `src/molq/client/async_*.py` made from these
   three, or `sdk/typescript/src/types.ts` by hand.
2. **Implement the serve side in Go.** The method's behavior belongs to the
   Go serve process (`serve/`, `scheduler/`, `registry/`); clients stay
   peers over public RPC.
3. **Regenerate.**

   ```bash
   uv run python tools/build_contract.py
   uv run python tools/generate_clients.py
   npm --prefix sdk/typescript test
   uv run python tools/check_generated.py
   ```

4. **Test every peer.** Add or update Go, `tests/v09` and
   `sdk/typescript/test` coverage (see the `molq-test` skill).
   `serve/result_test.go` checks real answers against `results`; add new methods
   there.
5. **Update the docs that describe the surface.** The reference pages under
   `docs/reference/` and `docs/cli.md`; `docs/spec/` when the normative
   contract changes (see the `molq-docs` skill).

## Done when

- Only source files and regenerated outputs changed.
- `uv run python tools/check_generated.py` reports no drift.
- Go, Python and TypeScript tests pass for the changed method.
- The docs describe the new or changed surface.
