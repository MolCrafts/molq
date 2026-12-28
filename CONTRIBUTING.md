# Contributing

Read AGENTS.md and docs/spec/molq-1-0-runtime-spec.md before changing architecture. There is one Runtime implementation and one public RPC contract; clients are peers. Do not restore old JobStore, Submitor, capability negotiation or direct client Scheduler access.

Install with uv sync --extra dev. tools/ci.sh defines every check, and .github/ci.toml says when each one runs: tools/ci.sh python runs pytest with coverage (80% floor, including Runtime subprocesses), tools/ci.sh package builds the wheels from the sdist and smoke-tests an installed one outside the source checkout. Ruff runs through uvx pre-commit run --all-files. See Build and gates in AGENTS.md.

Schema changes start in tools/build_contract.py, those of answers and error kinds in tools/contract_results.py. Python façade changes start in objects.py, jobs.py and preferences.py of src/molq/client. Regenerate via tools/generate_clients.py, build/test sdk/typescript and run tools/check_generated.py. All affected client projections and documentation must agree.

Native Scheduler tests use bounded transport fixtures for exact directives/state/accounting/error behavior. Real POSIX Shell integration verifies accepted jobs survive session exit, execution plan semantics and identity-checked cancellation. Windows CI covers the remote control plane. Fixtures cannot establish live HPC resource/configuration support.

Use typed structured errors, explicit uncertain mutation outcomes, finite deadlines and bounded memory. No permanent coroutine/session/timer per Job. No SQLite transactions surrounding SSH or native scheduler operations.
