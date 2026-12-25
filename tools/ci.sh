#!/usr/bin/env bash
# The one definition of the repository checks. .github/ci.toml says when each task
# runs, on push or on master, and on which systems; tests/v09/test_ci_parity.py
# keeps its task list equal to this one. Ruff runs as a commit hook.
#
# Usage: tools/ci.sh TASK...   tasks: contract docs go race package python typescript windows
set -euo pipefail
cd "$(dirname "$0")/.."
export CGO_ENABLED=0

serve_binary() {
  mkdir -p src/molq/_bin
  go build -o src/molq/_bin/molq ./cmd/molq
}

typescript_packages() {
  (cd sdk/typescript && npm ci)
}

task_contract() {
  typescript_packages
  uv sync --extra dev
  uv run python tools/check_generated.py
  uv run ty check src/
}

task_docs() {
  uv run --extra docs zensical build --strict
}

task_go() {
  go test ./...
}

task_race() {
  # Compile first: the scheduler tests have deadlines of half a second, which a
  # compiler on every core makes them miss.
  CGO_ENABLED=1 go test -race -run '^$' ./... >/dev/null
  CGO_ENABLED=1 go test -race ./...
}

task_package() {
  local work
  work=$(mktemp -d)
  trap 'rm -rf "$work"' RETURN
  uv run --no-project --with build --with twine python tools/build_wheels.py --out "$work/dist" --sdist
  uv run --no-project --with twine twine check --strict "$work"/dist/*
  uv venv --quiet --seed "$work/venv"
  # The host's own wheel, then its dependencies from the index.
  "$work/venv/bin/python" -m pip install --quiet --no-deps --no-index --find-links "$work/dist" molcrafts-molq
  "$work/venv/bin/python" -m pip install --quiet --find-links "$work/dist" molcrafts-molq
  (cd "$work" && "$work/venv/bin/python" "$OLDPWD/tools/check_wheel.py" && "$work/venv/bin/molq" --version && "$work/venv/bin/molq" --help >/dev/null)
}

task_python() {
  serve_binary
  uv sync --extra dev
  uv run pytest -q --junitxml=junit.xml --cov=molq --cov-branch --cov-report=json:coverage.json
}

task_typescript() {
  serve_binary
  uv sync --extra dev
  typescript_packages
  MOLQ_TEST_PYTHON="$PWD/.venv/bin/python" npm --prefix sdk/typescript test
  (cd sdk/typescript && npm pack --dry-run)
}

# Windows is a remote control plane: serve compiles, its tests compile, and the
# client tests that need no local service pass.
task_windows() {
  mkdir -p src/molq/_bin
  go build -o src/molq/_bin/molq.exe ./cmd/molq
  go test ./... -run '^$'
  uv sync --extra dev
  uv run pytest -q tests/v09/test_control_plane.py tests/v09/test_contract.py tests/v09/test_wire.py -k "not no_service"
}

[ "$#" -gt 0 ] || { sed -n 's/^# Usage: //p' "$0"; exit 2; }
for name in "$@"; do
  declare -F "task_$name" >/dev/null || { echo "unknown task: $name" >&2; exit 2; }
done
for name in "$@"; do
  echo "== $name"
  "task_$name"
done
