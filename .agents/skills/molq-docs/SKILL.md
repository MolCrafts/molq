---
name: molq-docs
description: Updates the molq user manual under docs/ and the normative 1.0 specs, and builds the site strictly. Use when a change alters user-visible behavior, the CLI, the SDKs, configuration or the RPC contract, or when a docs page is wrong.
---

# molq-docs

AGENTS.md `## Documentation` sets no rules beyond the `docs/` site; the 1.0
specs in `docs/spec/` are the normative contract. The site is built with
Zensical from `zensical.toml`, which excludes `docs/spec/` from the
published manual.

## Steps

1. **Find the page that owns the topic.** The navigation in `zensical.toml`
   maps each page: user guide pages such as `docs/jobs.md` and
   `docs/configuration.md`, the API reference under `docs/reference/`, and
   the CLI in `docs/cli.md`.
2. **Change the spec first when the contract changes.** Update
   `docs/spec/molq-1-0-runtime-spec.md` (or the principles) before or with
   the code, then the user pages that describe it.
3. **Edit the page.** Describe what the code does now; client projections
   and documentation must agree (`CONTRIBUTING.md`).
4. **Register a new page.** Add it to `nav` in `zensical.toml`.
5. **Build strictly.**

   ```bash
   uv sync --extra docs
   uv run --extra docs zensical build --strict
   ```

## Done when

- Every page touched by the change describes current behavior.
- A new page appears in `nav`.
- `uv run --extra docs zensical build --strict` passes.
