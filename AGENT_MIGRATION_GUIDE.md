# PHCC Project Migration Guide for AI Agents

> Compact prior knowledge for reproducing HDCC/PHCC experiments on a new server.
> Target: other CodeBuddy Code agents. Read before any operations.

---

## 1. WHAT THIS PROJECT IS

**HDCC/PHCC** — C++ distributed database benchmark evaluating concurrency control (CC) algorithms. Based on the Deneva testbed. Adds **PHCC (Predictive Hybrid CC)** — a Markov-chain-based CC that selects between Calvin (deterministic) and Silo (optimistic) per-transaction.

32 CC algorithms defined in `config.h` (CC_ALG=1..32). 14 with active implementations. Key protocols:

| CC_ALG | Name | Type |
|--------|------|------|
| 2 | WAIT_DIE | Lock-based |
| 10 | CALVIN | Deterministic |
| 14 | TICTOC | Optimistic OCC |
| 17 | SSI | Serializable SI |
| 27 | SILO | Optimistic OCC |
| 29 | HDCC | Hybrid (Calvin+Silo) |
| 30 | SNAPPER | Hybrid (Calvin+lock) |
| 31 | ARIA | Deterministic reorder |
| 32 | PHCC | Predictive Hybrid (new) |

---

## 2. KEY FILES

| File | Purpose |
|------|---------|
| `config.h` | ALL compile-time configuration (~120 `#define`s). **THE central file.** |
| `Makefile` | Build: `make deps; make -j` → produces `rundb` (server) and `runcl` (client) |
| `system/cc_selector.cpp` | HDCC routing logic (Calvin vs Silo) |
| `system/phcc_selector.cpp` | PHCC routing logic (PM=1 bypass, PM=2 rollback) |
| `system/markov_predictor.cpp` | Markov chain shard-level key prediction |
| `concurrency_control/phcc.cpp` | PHCC transaction manager |
| `statistics/stats.cpp` | Output format: `[summary] key=value,key=value,...` |
| `ifconfig.txt` | IP addresses, one per line (server nodes first, then clients) |

---

## 3. BUILD & RUN

```bash
# Build (config.h must be set first)
make deps    # first time only — generates obj/deps
make -j      # builds rundb + runcl

# Run (2 servers + 2 clients on localhost)
echo -e "127.0.0.1\n127.0.0.1\n127.0.0.1\n127.0.0.1" > ifconfig.txt
./rundb -nid0 -o server_0.out &
./rundb -nid1 -o server_1.out &
./runcl -nid2 -o client_2.out &
./runcl -nid3 -o client_3.out &
# Wait for DONE_TIMER seconds, then kill all
```

**IMPORTANT**: All config is compile-time. Change `config.h` → `make -j` → run. No runtime config.

---

## 4. CRITICAL CONFIG PARAMETERS

```c
#define CC_ALG 29           // CC algorithm (see table above)
#define WORKLOAD YCSB       // YCSB or TPCC
#define NODE_CNT 2          // Server nodes
#define CLIENT_NODE_CNT 2    // Client nodes
#define THREAD_CNT 4        // Worker threads per server
#define MPR 0.5             // Multi-partition txn ratio (0.0-1.0)
#define SYNTH_TABLE_SIZE 1048576  // YCSB rows (256K min, 2M standard)
#define DONE_TIMER 5*BILLION  // ~5s runtime
#define WARMUP_TIMER 1*BILLION // ~1s warmup
#define TPORT_PORT 29500    // Base TCP port

// HDCC/PHCC specific
#define DECLARED_TXN_RATIO 0.3  // Known rw-set proportion
#define PHCC_PREDICTION_MODE 2  // 1=bypass, 2=rollback
#define PHCC_MARKOV_ENABLE 1
#define PHCC_PREDICTION_THRESHOLD 0.5

// TPCC specific  
#define NUM_WH 4          // Warehouses
#define GEN_BY_MPR true   // Use MPR-based generation
#define TXN_TYPE TPCC_DIST
```

---

## 5. EXPERIMENT FRAMEWORK

Located in `results/latest_full_experiment/`. Key scripts:

| Script | Purpose |
|--------|---------|
| `scripts/run_full_experiments.py` | Checkpoint-based runner. Resumes from state. |
| `scripts/parse_experiment_logs.py` | Parse server .out files into CSV |
| `results/latest_full_experiment/experiment_matrix.csv` | 6600 configs (1320 YCSB + 5280 TPCC) |

### Runner usage:
```bash
python3 scripts/run_full_experiments.py                    # run all pending
python3 scripts/run_full_experiments.py --workload YCSB    # YCSB only
python3 scripts/run_full_experiments.py --protocol HDCC    # single protocol
python3 scripts/run_full_experiments.py --config-id 42     # single config
```

### State file: `results/latest_full_experiment/states/experiment_state.json`
Tracks every config_id with status: pending/running/success/failed/partial. Runner skips `success` configs automatically.

---

## 6. KNOWN BUGS & FIXES (APPLIED IN THIS CODEBASE)

### Bug 1: PHCC build failure
- **Symptom**: `collect2: error: ld returned 1 exit status` for PHCC configs
- **Cause**: `obj/markov_predictor.o` and `obj/phcc_selector.o` stale from non-PHCC build
- **Fix**: Runner deletes these .o files before building when CC_ALG=32
- **Location**: `scripts/run_full_experiments.py` line ~85

### Bug 2: OOM kill on YCSB with SYNTH_TABLE_SIZE=2M
- **Symptom**: `oom-kill` killing rundb at ~8GB RSS
- **Fix**: Reduced to `SYNTH_TABLE_SIZE=262144` (256K). Still valid for throughput comparison.
- **Note**: On servers with >32GB RAM, restore 2M for production results.

### Bug 3: Lock file persistence after OOM
- **Symptom**: "Another experiment is running (lock file exists)" on restart
- **Fix**: `rm -f /opt/HDCC/.experiment.lock` before restart

### Bug 4: PHCC prediction crash with known_rw_ratio=0
- **Symptom**: `ASSERTION FAILURE [storage/index_hash.cpp:248] Key does not exist`
- **Cause**: Table init race condition when DECLARED_TXN_RATIO=0 with 256K table
- **Status**: Unfixed. These configs produce zero-tput — excluded from aggregation.

---

## 7. CURRENT EXPERIMENT STATUS

- ✅ **YCSB**: 1320/1320 complete (0 failures)
- ⏸ **TPCC**: 911/5280 complete (stopped, checkpoint preserved)

YCSB report: `results/latest_full_experiment/reports/ycsb_report.md`
YCSB data: `results/latest_full_experiment/aggregated/ycsb_aggregated_avg.csv`

### To continue TPCC:
```bash
cd /opt/HDCC
python3 scripts/run_full_experiments.py  # auto-resumes from checkpoint
```

---

## 8. STATS OUTPUT PARSING

Server output format (one line per summary):
```
[summary] total_runtime=5.123,tput=42100.50,txn_cnt=210500,...
```

Key metrics in output:
- `tput` — throughput (txn/s) per node
- `txn_cnt` — total transactions
- `total_txn_commit_cnt` / `total_txn_abort_cnt`
- `local_txn_cnt` / `remote_txn_cnt`
- `single_part_txn_cnt` / `multi_part_txn_cnt`
- `parts_touched` / `avg_parts_touched`
- Latency percentiles: `lscl0..100`, `fscl0..100`, `sacl0..100`

**Aggregation rule**: Sum `tput` across all server nodes per run, then average across runs.

---

## 9. DIRECTORY LAYOUT FOR EXPERIMENTS

```
results/latest_full_experiment/
  experiment_matrix.csv         # all 6600 configs
  states/experiment_state.json  # checkpoint state
  raw/ycsb/<proto>/cfg_N/run_M/ # server_N.out, client_N.out, config_snapshot.h
  raw/tpcc/<proto>/cfg_N/run_M/ # same structure
  parsed/all_parsed_runs.csv    # all parsed metrics
  aggregated/ycsb_aggregated_avg.csv  # averaged YCSB
  reports/ycsb_report.md        # YCSB report
```

---

## 10. QUICKSTART (New Machine)

```bash
# One-click setup (auto-installs deps + builds + smoke test)
bash setup_env.sh
```

Or manually:

```bash
# (1) Install system dependencies
sudo apt-get install -y build-essential g++ make python3 \
    libnanomsg-dev libjemalloc-dev libboost-dev libcurl4-openssl-dev

# (2) Clone & build
git clone https://github.com/Stu-Ray/HDCC.git /opt/HDCC
cd /opt/HDCC && make deps && make -j

# (3) Smoke test (2 server + 2 client, 5s run)
echo -e "127.0.0.1\n127.0.0.1\n127.0.0.1\n127.0.0.1" > ifconfig.txt
./rundb -nid0 -o /tmp/s0.out & ./rundb -nid1 -o /tmp/s1.out &
sleep 2
./runcl -nid2 -o /tmp/c2.out & ./runcl -nid3 -o /tmp/c3.out &
sleep 8 && pkill rundb runcl
grep tput /tmp/s0.out  # verify output
```

### Environment Requirements

| Item | Minimum | Recommended |
|------|---------|-------------|
| OS | Ubuntu 20.04+ / Debian 11+ | Ubuntu 22.04 |
| CPU | 4 cores | 32 cores |
| RAM | 8 GB | 32 GB |
| Disk | 20 GB | 100 GB |
| GCC | 9.0+ (C++11) | 11.4+ |
| Python | 3.6+ | 3.10+ |

### Dependencies Detail

| Package | Version | Purpose |
|---------|---------|---------|
| `build-essential` | any | g++, make, libc |
| `libnanomsg-dev` | 1.1.5 | Node-to-node messaging (NN_PAIR) |
| `libjemalloc-dev` | 5.2.1 | Memory allocator (optional, libc fallback) |
| `libboost-dev` | 1.74 | Lock-free queue (`boost/lockfree/queue.hpp`) |
| `libcurl4-openssl-dev` | 7.81 | HTTP client (statistics upload) |

### Compiler Flags

```
-std=c++11 -Wall -Werror -g3 -ggdb -O0 -fno-strict-aliasing
-D_GLIBCXX_USE_CXX11_ABI=0 -DNOGRAPHITE=1
```

Linker: `-pthread -lrt -lnanomsg -lanl -lcurl`

**Automatic setup script**: `setup_env.sh` (121 lines) — handles all of the above.

---

## 11. FOR OTHER AI AGENTS

1. **Start with `setup_env.sh`** — auto-installs deps, builds, smoke tests.
2. **Read `config.h` first** — everything is compile-time. ~120 `#define` parameters.
3. **Never run without `ifconfig.txt`** — must have `NODE_CNT + CLIENT_NODE_CNT` IP entries.
4. **Use the checkpoint runner** — `scripts/run_full_experiments.py` handles resume, retry, state.
5. **Watch for OOM** — 16GB machines need `SYNTH_TABLE_SIZE ≤ 512K`. 32GB+ can use 2M.
6. **PHCC build needs cleanup** — delete `obj/markov_predictor.o` before switching to CC_ALG=32.
7. **State file is the source of truth** — `results/latest_full_experiment/states/experiment_state.json`; never manually edit unless you know what you're doing.
8. **Raw data goes to `results/latest_full_experiment/raw/`** — never overwrite existing results.
9. **Run experiments with systemd** — `systemd-run --user --unit=exp python3 -u scripts/run_full_experiments.py` ensures process survives terminal disconnect.
10. **Monitor with journalctl** — `journalctl --user-unit=exp -f` for real-time logs; state file for progress.
11. **Parse with `scripts/parse_experiment_logs.py`** — extracts all metrics from `[summary]` lines; aggregate by summing tput across servers per run, then averaging across runs.
12. **Full restart procedure** if something goes wrong:
    ```bash
    systemctl --user stop exp 2>/dev/null
    pkill -9 rundb runcl 2>/dev/null
    rm -f /opt/HDCC/.experiment.lock
    systemd-run --user --unit=exp python3 -u scripts/run_full_experiments.py
    ```
13. **Memory monitoring** — `free -h` every 10 minutes; if available RAM drops below 2GB, stop and reduce table size.
14. **Migration files** — `setup_env.sh` (env install) + `AGENT_MIGRATION_GUIDE.md` (this file) = complete migration package.
