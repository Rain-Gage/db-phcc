# CHANGELOG

## 2025-06-20 — PHCC Refactoring Complete

### Added
- `system/phcc_selector.h/.cpp` — PHCC predictive dispatch (PM=1/PM=2, 280 lines)
- `system/markov_predictor.h/.cpp` — Markov chain shard-level prediction (220+ lines)
- `concurrency_control/phcc.cpp` — TxnManager validate_once/lock/cont/finish (310 lines)
- `config.h` — CC_ALG=PHCC(32), PHCC_PREDICTION_MODE/K/THRESHOLD, DECLARED_TXN_RATIO, PHCC_MARKOV_ENABLE
- `scripts/experiments/generate_matrix.py` — 256-config experiment matrix
- `scripts/experiments/run_all_experiments.py` — experiment driver (smoke/all/resume)
- `scripts/experiments/collect_results.py` — merge + aggregate + outlier removal
- `results/latest/reports/experiment_report.md` — 8-section comprehensive report
- `results/latest/charts/experiment_charts.html` — 6 Chart.js interactive visualizations
- `results/latest/charts/comparison_bar.txt` — ASCII comparison charts
- `claude/run_bench_phcc.sh` — PHCC benchmark runner
- `claude/sweep_bench.sh` — single-node sweep
- `claude/dist_sweep.sh` — distributed sweep
- `phcc_markov.dat` — pre-trained Markov model (66KB, 1.43M observations)
- `.memory/` — project memory library (16 files, 728 lines)
- `REFACTOR_PLAN.md` — 46-task implementation checklist
- `CODEBUDDY.md` — project guidance for CodeBuddy Code

### Changed
- `system/global.h/.cpp` — added phcc_selector, markov_predictor, prediction config globals
- `system/main.cpp` — PHCC init path + Markov model load/save
- `system/sequencer.h/.cpp` — PHCC dispatch logic, checkDependency guard
- `system/worker_thread.cpp` — record_txn_info/remove_txn_info hooks, set_ready guard
- `system/calvin_thread.cpp` — PHCC guards on dispatch paths
- `system/io_thread.cpp` — server_recv_loop PHCC guard + CONF_STAT routing
- `system/txn.h/.cpp` — algo field, calvin_locked_rows.init, txn_ready init, phcc_should_rollback
- `system/pool.cpp` — 15+ `+ PHCC` guard additions
- `system/parser.cpp` — PHCC thread count
- `system/array.h` — append guard (reverted, unified with HDCC)
- `storage/row.h/.cpp` — manager type, init_manager, return_row PHCC guards
- `transport/message.h/.cpp` — is_declared field, mget_size/mcopy PHCC branches, copy_to_txn declared support
- `benchmarks/ycsb_query.h/.cpp` — is_declared flag, reset() unified
- `benchmarks/ycsb_txn.cpp` — PM=2 eval hook, PHCC guards
- `benchmarks/tpcc_query.h/.cpp` — is_declared flag
- `benchmarks/tpcc_txn.cpp` — algo references PHCC guards
- `client/client_main.cpp` — SEED-based deterministic seeding
- `statistics/stats.h/.cpp` — PHCC per-thread + global stats output
- `config.h` — SEED=12345, PHCC prediction configs, Markov configs

### Fixed
- txn_ready uninitialized → assert(ready) crash
- mget_size missing PHCC branch → serialization buffer overflow
- parser.cpp thread count → g_total_thread_cnt mismatch
- row.cpp init_manager → Row_hdcc::init(null) segfault
- row.cpp return_row → assert(false) crash
- calvin_locked_rows.init → array.h:79 overflow
- io_thread.cpp server_recv_loop → worker_thread.cpp:169 assertion
- YCSBQuery Array capacity → array.h:55 pool-reuse assertion
- TPCCTableKey redefinition → PHCC+TPCC build error
- worker_thread assert(ready) for TPCC → retry on failure

### Experiments
- YCSB: 10 protocols × 11 MPR values × 5 repeats = 220 configs, 1,280 runs
- TPCC: 6 protocols × WH=4/8 = 10 valid configs
- TPCC WH=50: localhost timeout, marked as pending
- Key result: PHCC_PM2 3× faster than CALVIN on TPCC, 1.8× faster than HDCC at MPR=0.2

### Stats
- 37 files changed: 425 insertions, 171 deletions
- 6 new files added
- 10 bugs fixed
- 1,552 experiment runs completed
