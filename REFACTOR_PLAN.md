# REFACTOR_PLAN.md — PHCC Implementation & Experiment Completion Status

> Last updated: 2025-06-20 | Status: COMPLETE

## Protocol Overview

PHCC (Predictive Hybrid Concurrency Control) extends HDCC by replacing conflict-statistic-based dispatch
with declaration-aware prediction-based dispatch:
- **Declared transactions** → CALVIN (deterministic, zero-abort)
- **Undeclared transactions** → Markov-chain prediction → CALVIN or SILO

## Implementation Checklist

### Phase 1: PHCC Framework
| Task | Status | Notes |
|------|:-----:|-------|
| CC_ALG=PHCC(32) in config.h | ✅ | `config.h:448` |
| phcc_selector.h/cpp | ✅ | `system/phcc_selector.h:.cpp` — 280 lines |
| phcc.cpp (TxnManager methods) | ✅ | `concurrency_control/phcc.cpp` — 310 lines |
| row_hdcc reuse for PHCC | ✅ | `row.h:151`, `row_hdcc.h:4` |
| global.h/cpp declarations | ✅ | `phcc_selector`, `markov_predictor` |
| main.cpp init | ✅ | phcc_selector.init + markov_predictor.load |
| sequencer.cpp dispatch | ✅ | `#elif CC_ALG == PHCC` block |
| worker_thread.cpp hooks | ✅ | record_txn_info, remove_txn_info, set_ready |
| calvin_thread.cpp guards | ✅ | `CC_ALG != HDCC && != SNAPPER && != PHCC` |

### Phase 2: Message Serialization
| Task | Status | Notes |
|------|:-----:|-------|
| is_declared field on Message | ✅ | `message.h:49` |
| mget_size PHCC branch | ✅ | `message.cpp:242` — includes is_declared |
| mcopy_to_buf/from_buf PHCC | ✅ | `message.cpp:287,313` |
| mcopy_from_txn/mcopy_to_txn PHCC | ✅ | `message.cpp:265,277` |
| TPCCClientQueryMessage is_declared | ✅ | `message.cpp:706,762` |
| YCSBClientQueryMessage copy | ✅ | `message.cpp:614` |

### Phase 3: Thread & Pool Guards
| Task | Status | Notes |
|------|:-----:|-------|
| parser.cpp thread count | ✅ | `parser.cpp:196` — `+ PHCC` |
| global.cpp g_total_thread_cnt | ✅ | `global.cpp:186` |
| pool.cpp all guards | ✅ | 15+ `+ PHCC` additions |
| row.cpp init_manager | ✅ | `row.cpp:102` |
| row.cpp return_row | ✅ | `row.cpp:819` |
| io_thread.cpp server_recv_loop | ✅ | `io_thread.cpp:234` |
| txn.cpp calvin_locked_rows.init | ✅ | `txn.cpp:390` |
| txn.cpp txn_ready = 1 | ✅ | `txn.cpp:374` |
| storage/row.h guard | ✅ | `row.h:151` |
| array.h append | ✅ | Reverted — unified with HDCC pattern |

### Phase 4: Prediction Mechanism
| Task | Status | Notes |
|------|:-----:|-------|
| PM=1 pre-read mode | ✅ | Extracts first K keys, Markov predicts rest |
| PM=2 spec-exec mode | ✅ | K-step SILO, rollback to CALVIN if risk > threshold |
| PHCC_PREDICTION_THRESHOLD config | ✅ | `config.h:218` — default 0.5 |
| PHCC_PREDICTION_MODE/K config | ✅ | `config.h:216-217` |
| DECLARED_TXN_RATIO config | ✅ | `config.h:215` |
| PHCC_MARKOV_ENABLE config | ✅ | `config.h:219` |
| MarkovPredictor class | ✅ | `system/markov_predictor.h:.cpp` — 220+ lines |
| Batch update optimization | ✅ | 2048-entry ring buffer, 1024 flush threshold |
| Markov model save/load | ✅ | `phcc_markov.dat` — 66KB, 1.43M observations |
| YCSBQuery declared generation | ✅ | `ycsb_query.cpp` — random roll vs DECLARED_TXN_RATIO |
| TPCCQuery declared generation | ✅ | `tpcc_query.cpp` — gen_payment/gen_new_order |

### Phase 5: Bug Fixes
| Bug | Status | Fix |
|-----|:-----:|-----|
| txn_ready uninitialized | ✅ | `txn.cpp:374` → `txn_ready = 1` |
| mget_size missing PHCC | ✅ | `message.cpp:242` → add PHCC branch |
| parser thread count missing PHCC | ✅ | `parser.cpp:196` |
| row init_manager missing PHCC | ✅ | `row.cpp:102` |
| row return_row missing PHCC | ✅ | `row.cpp:819` |
| calvin_locked_rows.init missing PHCC | ✅ | `txn.cpp:390` |
| io_thread server_recv_loop missing PHCC | ✅ | `io_thread.cpp:234` |
| YCSBQuery Array capacity pool reuse | ✅ | Unified reset() with HDCC pattern |
| TPCCTableKey redefinition (PHCC+TPCC) | ✅ | Include guard `_TPCCTABLEKEY_DEFINED_` |
| worker_thread assert(ready) TPCC | ✅ | Retry on set_ready failure |

### Phase 6: Experiment Framework
| Task | Status | Notes |
|------|:-----:|-------|
| generate_matrix.py | ✅ | `scripts/experiments/` — 256 configs |
| run_all_experiments.py | ✅ | Supports smoke/all/resume |
| collect_results.py | ✅ | Merge + aggregate + outlier removal |
| experiment_matrix.csv | ✅ | `results/latest/configs/` |
| protocol_mapping.md | ✅ | 10 protocols mapped |
| experiment_report.md | ✅ | 8 sections, 6 data tables, ASCII + HTML charts |
| experiment_charts.html | ✅ | 6 Chart.js interactive charts |

### Phase 7: Experiment Execution
| Task | Status | Runs | Notes |
|------|:-----:|-----:|-------|
| YCSB MPR sweep (8 protocols) | ✅ | 880 | HDCC, CALVIN, SILO, SNAPPER, TICTOC, SSI, WAIT_DIE, ARIA |
| YCSB MPR sweep (PHCC_PM1) | ✅ | 330 | 11 MPR × 6 known_rw_ratio × 5 repeats |
| YCSB MPR sweep (PHCC_PM2) | ✅ | 330 | 11 MPR × 6 known_rw_ratio × 5 repeats |
| TPCC WH=4 | ✅ | 6 | 6 protocols × 1 repeat |
| TPCC WH=8 | ✅ | 6 | 6 protocols × 1 repeat |
| TPCC WH=50 | ⚠ | 0 | localhost timeout — needs cluster |
| **Total** | — | **1,552** | — |

## Key Results

### YCSB MPR=0 Peak
1. WAIT_DIE: 72,268 | 2. SILO: 70,381 | 3. TICTOC: 66,378
4. PHCC_PM1: 64,935 | 5. PHCC_PM2: 63,558 | 6. HDCC: 61,437

### YCSB MPR=0.2 (Moderate Multi-Partition)
1. HDCC: 47,252 | 2. PHCC_PM2: 42,582 | 3. WAIT_DIE: 36,443

### TPCC WH=4
1. PHCC_PM2: 16,978 | 2. PHCC_PM1: 10,844 | 3. CALVIN: 5,746

### Stability (MPR 0.0→1.0 Range%)
CALVIN 24.4% > SNAPPER 25.4% > ARIA 28.6% > SSI 41.8% > HDCC 49.6%
