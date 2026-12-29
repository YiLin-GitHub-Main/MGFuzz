# MGFuzz

Feedback-guided 2PC fuzzing code for MongoDB 9.0.4 (P7.4 Step 4b). This release contains the runtime code for the 5h main experiment and the complete 19h four-policy ablation, plus its static contracts.

## 1. Environment

- Linux x86_64 (tested on Ubuntu 24.04), Python 3.12+.
- Python dependencies:
  ```bash
  python3 -m venv tools/mongodb/driver-venv
  tools/mongodb/driver-venv/bin/pip install -r requirements.txt
  ```
- LLVM 19.1.7 tools (`clang`, `llvm-cov`, `llvm-profdata`). Set `P74_LLVM_BIN` to their `bin` directory; the default is `build/llvm/bin`. The reference run used MongoDB's `mongo_toolchain_v5` LLVM 19.1.7 toolchain.
- Bazelisk 1.26.0. The MongoDB checkout's `.bazeliskrc` pins Bazel `7.5.0-mongo_90b8a7b661`; `scripts/build_mongod.sh` uses `tools/mongodb/bin/bazelisk` if present, otherwise `bazelisk`/`bazel` from `PATH`, and accepts `BAZELISK` / `BAZELISK_HOME` overrides.

## 2. From-zero MongoDB 9.0.4 build

- Base source: `https://github.com/mongodb/mongo.git`, tag `r9.0.4`, commit `246de92935f8636f4f90889d418b31ae70dbaafd`.
- Required patch: `config/patches/mongodb-9.0.4-coverage-dump.patch`. It is the diff from the reference checkout's local commit `73b6bc1bbaeadd2b7068b1f8b0053975417378f5` and adds the test-only `coverageDump` command used to flush and reset per-case LLVM counters (`p74_step3_warm.py`), plus the Bazel `rules_poetry` build fix and C++20 probe.
- Checkout and apply the patch:
  ```bash
  git clone --branch r9.0.4 --depth 1 https://github.com/mongodb/mongo.git upstream/mongo
  (cd upstream/mongo && git apply ../../config/patches/mongodb-9.0.4-coverage-dump.patch)
  ```
- Exact instrumented build command (also wrapped by `scripts/build_mongod.sh`):
  ```bash
  cd upstream/mongo
  export BAZELISK_HOME="$PWD/../../tools/mongodb/bazelisk-cache"
  "$PWD/../../tools/mongodb/bin/bazelisk" build --config=local --jobs=2 \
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
  ```
- Expected binary layout under the repository root:
  - Instrumented `mongod`: `upstream/mongo/bazel-bin/src/mongo/db/mongod` (required).
  - Official uninstrumented `mongos` used by the experiments: `tools/mongodb/reference/mongodb-linux-x86_64-ubuntu2404-9.0.4/bin/mongos`. Download and unpack:
    ```bash
    mkdir -p tools/mongodb/reference
    curl -LO https://fastdl.mongodb.org/linux/mongodb-linux-x86_64-ubuntu2404-9.0.4.tgz
    sha256sum mongodb-linux-x86_64-ubuntu2404-9.0.4.tgz  # 5e85bf685450287a1e7e073da3ae39677ffe7f00c01a86dec31283ccc2cf2dcc
    tar -xzf mongodb-linux-x86_64-ubuntu2404-9.0.4.tgz -C tools/mongodb/reference/
    ```
  - Optional built `mongos`: `upstream/mongo/bazel-bin/src/mongo/s/mongos`. The code prefers this path when it exists; for the reference setup, leave it absent and use the official reference `mongos` above.
  - The classifier also reads source context from `upstream/mongo/src/mongo`.

## 3. Static contracts

`config/baselines/` contains the frozen JSON inputs used at startup, so the 5h/19h runtime does not require a historical `runs/` tree:

- `mutation_manifest.json` (P7.4 Step 2 24-cell seed pool)
- `operator_manifest.json` (P7.4 Step 2b W01-W08 operators)
- `branch_classification.json` (P7.4_recalc_1 classification)
- `p73_final_baseline_freeze.json` (P7.3 frozen baseline)
- `failpoint_audit.json` (P7.3 failpoint audit)
- `p73_freeze_targets.json` (freeze acceptance targets referenced by the freeze metadata)
- `p74_step4_runtime_baseline.json` (precomputed initial code baseline and historical function map)

The loader prefers `config/baselines/` and keeps the old `runs/` paths only as a development fallback. Legacy `buzzbee_p*` strings in the code are stable database namespace labels used by the frozen experiments, not a BuzzBee dependency.

## 4. Run and reproduce

1. Install the Python environment from section 1 (`pip install -r requirements.txt`).
2. Pure-logic unit tests (no historical runs):
   ```bash
   bash scripts/run_logic_tests.sh
   ```
   Two classification assertions self-skip when `upstream/mongo/src/mongo` is absent; they run after step 2.
3. Fast end-to-end smoke test (one cold-start iteration, about 2 minutes on the reference 8-CPU VM; writes `runs/p74_step4_smoke`; requires the instrumented MongoDB build):
   ```bash
   tools/mongodb/driver-venv/bin/python scripts/p74_step4_orchestrator.py \
     --queue config/formal_queue_smoke.json --output runs/p74_step4_smoke
   ```
4. 5h main experiment (writes `runs/p74_step4_main`):
   ```bash
   tools/mongodb/driver-venv/bin/python scripts/p74_step4_orchestrator.py \
     --queue config/formal_queue_5h.json --output runs/p74_step4_main
   ```
5. 19h complete four-policy ablation (8 runs; writes `runs/p74_step4_19h`):
   ```bash
   tools/mongodb/driver-venv/bin/python scripts/p74_step4_orchestrator.py \
     --queue config/formal_queue_19h.json --output runs/p74_step4_19h
   ```
   Parse-only queue validation (starts no campaign):
   ```bash
   tools/mongodb/driver-venv/bin/python scripts/p74_step4_orchestrator.py \
     --validate-queue config/formal_queue_19h.json
   ```
6. Aggregate a completed campaign:
   ```bash
   tools/mongodb/driver-venv/bin/python scripts/p74_step4a_aggregate.py \
     --runs-root runs/p74_step4_19h --output runs/p74_step4_19h/aggregate
   ```

The orchestrator refuses to append to an existing campaign, so use a fresh `--output` directory. `config/formal_queue_part1_7h.json` reproduces the completed Part 1 subqueue (5h main + Random 2h control). No experiment logs, coverage dumps, or `runs/` data are included in this repository.
