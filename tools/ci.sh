#!/usr/bin/env bash
# The one definition of the repository checks. CI (.github/workflows/test.yml)
# and the git hooks (.pre-commit-config.yaml) both call this script, so a
# change here changes both. tests/v09/test_ci_parity.py keeps the two callers
# on the same task list. CI alone adds the OS/Python matrix, the Windows
# control plane job and the workflow policy check.
#
# Usage: tools/ci.sh TASK...   tasks: lint docs go race package python typescript
set -euo pipefail
cd "$(dirname "$0")/.."
export CGO_ENABLED=0

serve_binary() {
  mkdir -p src/molq/_bin
  go build -o src/molq/_bin/molq ./cmd/molq
}

task_lint() {
  uv sync --extra dev
  uv run python tools/check_generated.py
  uv run ruff check src tests tools examples
  uv run ruff format --check src tests tools examples
  uv run ty check src/
}

task_docs() {
  uv run --extra docs zensical build --strict
}

task_go() {
  go test ./...
}

task_race() {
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
  (cd sdk/typescript && if [ -f package-lock.json ]; then npm ci; else npm install; fi)
  MOLQ_TEST_PYTHON="$PWD/.venv/bin/python" npm --prefix sdk/typescript test
  (cd sdk/typescript && npm pack --dry-run)
}

[ "$#" -gt 0 ] || { sed -n 's/^# Usage: //p' "$0"; exit 2; }
for name in "$@"; do
  declare -F "task_$name" >/dev/null || { echo "unknown task: $name" >&2; exit 2; }
done
for name in "$@"; do
  echo "== $name"
  "task_$name"
done
