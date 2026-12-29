# MGFuzz

Feedback-guided 2PC fuzzing code for MongoDB 9.0.4 (P7.4 Step 4b).

## Environment
- Python 3.12+; `python3 -m venv tools/mongodb/driver-venv && tools/mongodb/driver-venv/bin/pip install -r requirements.txt` (then activate).
- External prerequisites: LLVM 19 (`P74_LLVM_BIN`, default `build/llvm/bin`) and an instrumented MongoDB 9.0.4 build under `upstream/mongo`.
- The 5h campaign expects local P7.2/P7.3/P7.4 seed/baseline artifacts under `runs/` (not distributed); legacy `buzzbee_p*` strings are stable data labels, not a BuzzBee dependency.

## Unit tests (pure logic)
`bash scripts/run_logic_tests.sh`  # integration: `test_p74_step4.py` requires local prep runs/reports

## 5h main experiment
`python3 scripts/p74_step4_orchestrator.py --queue config/formal_queue_5h.json --output runs/p74_step4_main`

## Exact Part 1 run (5h + Random 2h control)
`python3 scripts/p74_step4_orchestrator.py --queue config/formal_queue_part1_7h.json --output runs/p74_step4_main`

## Aggregation and plots
`python3 scripts/p74_step4a_aggregate.py --runs-root runs/p74_step4_main --output runs/p74_step4_main/aggregate`
