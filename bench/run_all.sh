#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"
.venv/bin/python -m pytest bench/tests -q
.venv/bin/python -m bench.run_benchmarks "$@"
