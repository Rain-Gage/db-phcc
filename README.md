# HDCC / PHCC — Distributed Concurrency Control Benchmark

HDCC is a hybrid concurrency control that adaptively employs **Calvin** and **Silo** in the same system.
**PHCC** extends HDCC with **Markov-chain prediction** for transaction dispatch.

Based on the Deneva testbed ([VLDB 2017](https://www.vldb.org/pvldb/vol10/p553-harding.pdf)).

---

## Architecture

```
┌─────────────┐    CL_QRY     ┌──────────────────────────────────────┐
│  Client     │──────────────→│         Sequencer                    │
│  runcl      │               │  ┌─────────────────────────────────┐│
│  -nid[M]    │               │  │  PHCCSelector / CCSelector      ││
└─────────────┘               │  │  (declared? → Calvin : predict) ││
                               │  └─────────┬───────────────────────┘│
                               │            │                        │
                               │     ┌──────▼──────────┐             │
                               │     │ Calvin path      │ Silo path  │
                               │     │ seq→lock→worker  │ worker     │
                               │     └──────┬───────────┘            │
                               └────────────┼────────────────────────┘
                                            │
                    ┌───────────────────────┼───────────────────────┐
                    │                       │                       │
              ┌─────▼─────┐          ┌──────▼──────┐         ┌─────▼─────┐
              │ Worker 0  │          │  Worker 1   │   ...   │  Worker N │
              │ run_txn() │          │  run_txn()  │         │ run_txn() │
              └───────────┘          └─────────────┘         └───────────┘
                    │                       │                       │
              ┌─────▼─────┐          ┌──────▼──────┐         ┌─────▼─────┐
              │ Row_hdcc  │          │  Row_hdcc   │         │ Row_hdcc  │
              │ lock_get  │          │  lock_get   │         │ lock_get  │
              │ validate  │          │  validate   │         │ validate  │
              └───────────┘          └─────────────┘         └───────────┘

PHCC Prediction Flow:
  CL_QRY → is_declared? ─YES→ CALVIN (deterministic)
           └NO→ extract_first_K_keys → MarkovPredictor.predict()
                → conflict estimation → risk > threshold? ─YES→ CALVIN
                                                          └NO→ SILO
```

## Supported CC Algorithms (32 total)

| Algorithm | CC_ALG | Type | Description |
|-----------|:------:|------|-------------|
| **PHCC** | 32 | Predictive Hybrid | Markov-chain prediction + Calvin/Silo dispatch |
| HDCC | 29 | Hybrid | Calvin + Silo adaptive |
| SNAPPER | 30 | Hybrid | Calvin + Wait-Die |
| ARIA | 31 | Deterministic | Reordering-based |
| CALVIN | 10 | Deterministic | Batch-ordered locks |
| SILO | 27 | Optimistic | OCC with epoch validation |
| TICTOC | 14 | Optimistic | Timestamp-based OCC |
| FOCC/BOCC | 15/16 | Optimistic | Forward/Backward OCC |
| SSI/WSI | 17/18 | Snapshot | Serializable/Write SI |
| WAIT_DIE | 2 | Lock-based | 2PL with Wait-Die deadlock prevention |
| NO_WAIT | 1 | Lock-based | 2PL no-wait |
| MVCC | 5 | Multi-version | Timestamp-based MVCC |
| MAAT | 11 | Optimistic | MaaT effective OCC |
| ... | — | — | +17 more |

## Quick Start

```bash
# Build
make deps && make -j

# Single-node test (2 processes)
printf '127.0.0.1\n127.0.0.1\n' > ifconfig.txt
./rundb -nid0 &
./runcl -nid1 &

# 2-node distributed (4 processes)
printf '127.0.0.1\n127.0.0.1\n127.0.0.1\n127.0.0.1\n' > ifconfig.txt
./rundb -nid0 & ./rundb -nid1 &
./runcl -nid2 & ./runcl -nid3 &

# Switch CC algorithm (edit config.h then rebuild)
sed -i 's/#define CC_ALG .*/#define CC_ALG PHCC/' config.h

# All runtime arguments
./rundb -h
```

## PHCC Configuration

```c
#define CC_ALG PHCC                       // Enable PHCC (default: HDCC)
#define PHCC_PREDICTION_MODE 1            // 1=pre-read, 2=spec-exec
#define PHCC_PREDICTION_K 2               // First K items for prediction
#define PHCC_PREDICTION_THRESHOLD 0.5     // Conflict risk threshold
#define DECLARED_TXN_RATIO 0.3            // Ratio of declared transactions
#define PHCC_MARKOV_ENABLE 1              // Markov chain prediction
#define PHCC_MARKOV_MODEL_PATH "./phcc_markov.dat"  // Pre-trained model
```

## Experiments

```bash
# Full experiment matrix (256 configs × 5 repeats)
python3 scripts/experiments/generate_matrix.py
python3 scripts/experiments/run_all_experiments.py all

# Smoke test (8 configs)
python3 scripts/experiments/run_all_experiments.py smoke

# Collect and aggregate results
python3 scripts/experiments/collect_results.py
```

**Results**: `results/latest/reports/experiment_report.md`  
**Charts**: `results/latest/charts/experiment_charts.html`

### Key Experiment Results

| Protocol | YCSB MPR=0 | YCSB MPR=0.2 | TPCC WH=4 |
|----------|----------:|------------:|---------:|
| PHCC_PM2 | 63,558 | 42,582 | 16,978 |
| HDCC | 61,437 | 47,252 | 5,185 |
| CALVIN | 42,469 | 35,700 | 5,746 |
| SILO | 70,381 | 29,655 | 1,917 |
| WAIT_DIE | 72,268 | 36,443 | 1,931 |

## Project Files

| File | Description |
|------|-------------|
| `CODEBUDDY.md` | CodeBuddy Code guidance |
| `REFACTOR_PLAN.md` | Implementation checklist (46 tasks, all complete) |
| `CHANGELOG.md` | Change log |
| `phcc_markov.dat` | Pre-trained Markov model (66KB) |

## Dependencies

- C++11 compiler (g++)
- nanomsg (nanomsg.org)
- jemalloc
- Boost (lockfree/queue)

## Reference

Deneva: An Evaluation of Distributed Concurrency Control  
Rachael Harding, Dana Van Aken, Andrew Pavlo, Michael Stonebraker, VLDB 2017
