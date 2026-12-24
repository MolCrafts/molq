---
name: molq-test
description: Writes or changes molq tests and runs the Go serve tests, the Python client tests and the TypeScript SDK tests the way CI runs them. Use when adding or changing behavior in the serve process, a Scheduler, the CLI or an SDK, or when a test fails.
---

# molq-test

molq has three suites: Go tests for the serve process (scheduler fixtures,
local Shell execution), Python client tests in `tests/v09`, and the
TypeScript SDK tests in `sdk/typescript/test`. AGENTS.md `## Testing` owns
the rules; `## Build and gates` owns the commands.

## Steps

1. **Pick the suite that owns the behavior.** Serve, registry, Scheduler and
   Transport changes get Go tests beside the package (`scheduler/`,
   `serve/`, `registry/`, `protocol/`); client changes get a test in
   `tests/v09/`; SDK changes get one in `sdk/typescript/test/`.
2. **Write the test with real state.** Use real SQLite and temporary files
   (AGENTS.md `## Testing`). Do not present a scheduler fixture test as
   evidence for live HPC resources.
3. **Run the Go tests.** `CGO_ENABLED=0 go test ./...`, or one package with
   `CGO_ENABLED=0 go test ./scheduler/...`.
4. **Build the serve binary, then run the Python tests.** The client tests
   talk to the current binary, as in `.github/workflows/test.yml`:

   ```bash
   mkdir -p src/molq/_bin
   go build -o src/molq/_bin/molq ./cmd/molq
   uv sync --extra dev
   uv run pytest tests/v09/test_wire.py -q
   uv run pytest --cov=molq --cov-report=xml
   ```

5. **Run the TypeScript tests when the SDK or contract changed.**
   `npm --prefix sdk/typescript ci`, then `npm --prefix sdk/typescript test`.
6. **Keep the platform split.** Windows CI runs only the remote control-plane
   tests (`test_control_plane.py`, `test_contract.py`, `test_wire.py`);
   POSIX/Bash local execution belongs to Linux/macOS tests.

## Done when

- The new or changed behavior has a test in the suite that owns it.
- `CGO_ENABLED=0 go test ./...` passes.
- `uv run pytest --cov=molq --cov-report=xml` passes, coverage floor
  included.
- `npm --prefix sdk/typescript test` passes when the SDK or contract changed.
