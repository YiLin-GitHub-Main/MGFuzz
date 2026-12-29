#!/usr/bin/env bash
# Pure-logic unit tests for the MGFuzz 5h runtime dependency closure.
# Tests needing the upstream MongoDB source tree skip themselves when upstream/
# is not present (see test_p73_classification.py).
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"
if [[ -z "${PYTHON:-}" ]]; then
  if [[ -x "$ROOT/tools/mongodb/driver-venv/bin/python" ]]; then
    PYTHON="$ROOT/tools/mongodb/driver-venv/bin/python"
  else
    PYTHON=python3
  fi
fi
tests=(
  scripts/joint/test_branch_definition.py
  scripts/joint/test_p72_oracle.py
  scripts/joint/test_p73_classification.py
  scripts/joint/test_p73_multi_state.py
  scripts/joint/test_p73_sharded_oracle.py
  scripts/joint/test_p7_oracle.py
)
for t in "${tests[@]}"; do
  echo "=== $t"
  "$PYTHON" "$t"
done
echo "pure-logic tests: OK"
