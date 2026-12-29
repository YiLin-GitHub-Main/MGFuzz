#!/usr/bin/env bash
# Build the instrumented MongoDB 9.0.4 mongod used by MGFuzz.
# Prerequisites:
#   upstream/mongo checked out at tag r9.0.4 (commit
#   246de92935f8636f4f90889d418b31ae70dbaafd) with
#   config/patches/mongodb-9.0.4-coverage-dump.patch applied.
#   Bazelisk 1.26.0 (or a PATH-accessible bazelisk/bazel); the MongoDB
#   checkout's .bazeliskrc pins Bazel 7.5.0-mongo_90b8a7b661.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT/upstream/mongo"

if [[ ! -f src/mongo/db/commands/coverage_dump_cmd.cpp ]]; then
  echo "missing src/mongo/db/commands/coverage_dump_cmd.cpp;" >&2
  echo "apply config/patches/mongodb-9.0.4-coverage-dump.patch first" >&2
  exit 2
fi

BAZELISK="${BAZELISK:-$ROOT/tools/mongodb/bin/bazelisk}"
if [[ ! -x "$BAZELISK" ]]; then
  BAZELISK="$(command -v bazelisk || command -v bazel || true)"
fi
if [[ -z "$BAZELISK" ]]; then
  echo "Bazelisk/Bazel not found; install Bazelisk 1.26.0 or pass BAZELISK=..." >&2
  exit 2
fi

export BAZELISK_HOME="${BAZELISK_HOME:-$ROOT/tools/mongodb/bazelisk-cache}"
exec "$BAZELISK" build \
  --config=local --jobs=2 \
  --build_enterprise=False \
  --//bazel/config:build_atlas=False \
  --//bazel/config:js_engine=none \
  --allocator=system --opt=debug --debug_symbols=False --dbg_level=0 --fission=no \
  --copt=-fprofile-instr-generate --copt=-fcoverage-mapping \
  --linkopt=-fprofile-instr-generate \
  --define=MONGO_VERSION=9.0.4 \
  --define=GIT_COMMIT_HASH=246de92935f8636f4f90889d418b31ae70dbaafd \
  --per_file_copt=src/mongo/util/quick_exit.cpp@-DMONGO_COVERAGE \
  //src/mongo/db:mongod
