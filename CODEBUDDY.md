# CODEBUDDY.md

This file provides guidance to CodeBuddy Code when working with code in this repository.

## Project Overview

HDCC is a C++ distributed database benchmark for evaluating concurrency control algorithms. It is based on the Deneva testbed and adds a hybrid concurrency control (HDCC) that adaptively uses both Calvin and Silo within the same system. It supports 6+ CC algorithms selectable at compile-time.

## Build & Run

### Dependencies

- C++11 compiler (g++)
- nanomsg (nanomsg.org)
- jemalloc
- Boost (lockfree queue)

### Build Commands

```bash
make deps    # Generate dependency file (required first time)
make -j      # Build both rundb (server) and runcl (client)
make clean   # Clean build artifacts
```

Compilation output goes to `obj/`. Two binaries are produced:
- `rundb` — database server node
- `runcl` — client node (generates queries)

### Running

1. Create `ifconfig.txt` with one IP address per line for server and client nodes (total entries = NODE_CNT + CLIENT_NODE_CNT)
2. Start server nodes: `./rundb -nid[N]`
3. Start client nodes: `./runcl -nid[M]`

For a full list of runtime arguments: `./rundb -h`

### Automated Experiments

```bash
./scripts/run_experiments.py [experiment_name1] [experiment_name2]...
```

Key flags: `-e/--exec` (local), `-c` (remote cluster), `--skip` (skip existing results).
Experiment definitions are in `scripts/experiments.py`, deployment config in `scripts/run_config.py`.

### Local Benchmark Script

```bash
bash claude/run_bench.sh
```

Runs SILO, TICTOC, CALVIN, HDCC on localhost with 2 servers + 2 clients. Modifies `config.h` per-algorithm, rebuilds, and collects results.

## Architecture

### Code Organization

```
benchmarks/          — YCSB, TPCC, PPS workload implementations (query generation, schema, txn logic)
client/              — Client binary entry point, client thread, client-side query queue
concurrency_control/ — All CC algorithm implementations as row-level managers + algorithm managers
storage/             — Table, row, catalog, index (hash + btree)
system/              — Server binary entry point, global state, thread pool, pools, queues, parser
transport/           — nanomsg-based networking layer (TCP/IPC)
statistics/          — Stats collection and reporting
scripts/             — Experiment automation, deployment, plotting
claude/              — Benchmark runner, report, results from automated testing
```

### Entry Points

- **Server binary (`rundb`)** — `system/main.cpp`. Initializes global managers, spawns thread pool (worker threads, I/O threads for send/recv, plus algorithm-specific threads for Calvin/HCCA/Aria), runs experiment for configured duration, prints stats.
- **Client binary (`runcl`)** — `client/client_main.cpp`. Initializes client-side managers, spawns client threads that generate queries and send them to servers, plus I/O threads for networking.

Both binaries link against the same source files but exclude each other's `main.cpp` files (controlled by `DB_MAINS`/`CL_MAINS` in the Makefile).

### Thread Types (Server)

- **Worker threads** — Execute transactions: pull queries from work queue, perform CC, handle 2PC
- **Input threads** — Receive messages from other nodes via nanomsg
- **Output threads** — Send messages to other nodes via nanomsg
- **Abort thread** — Handles transaction abort/retry logic (not used by Calvin or Aria)
- **Calvin-specific threads** — `CalvinSequencerThread` (batching/ordering), `CalvinLockThread` (lock dispatch)
- **HDCC-specific threads** — Above + `ConflictThread` (periodically broadcasts conflict statistics between nodes)

### Thread Types (Client)

- **Client threads** — Generate transactions and send queries to server nodes
- **Input/Output threads** — Network I/O

### Configuration System

**All configuration is compile-time** through `#define` macros in `config.h`. There is no runtime config file. Key defines:

- `NODE_CNT` — number of server nodes
- `THREAD_CNT` — worker threads per server
- `WORKLOAD` — `YCSB`, `TPCC`, `PPS`, or `DA`
- `CC_ALG` — concurrency control algorithm (HDCC, CALVIN, SILO, SNAPPER, ARIA, TICTOC, etc.)
- `MAX_TXN_IN_FLIGHT` — max concurrent transactions per server
- `DONE_TIMER` / `WARMUP_TIMER` — experiment duration
- `MPR` — multi-partition transaction ratio
- `ZIPF_THETA` — YCSB skew parameter

To change a config value, edit `config.h` and rebuild. The `scripts/run_experiments.py` and `claude/run_bench.sh` scripts automate this by programmatically replacing `#define` lines in `config.h` between builds.

### Global State

All major data structures are global singletons declared in `system/global.h` and defined in `system/global.cpp`. This includes:
- `txn_man_pool`, `txn_pool`, `row_pool`, `access_pool` — object pools
- `work_queue` — pending transaction queue
- `abort_queue` — aborted transaction queue
- `msg_queue` — outgoing message queue
- `txn_table` — active transaction table
- `tport_man` — transport manager
- `glob_manager` — global lock/timestamp manager
- `simulation` — simulation manager (timing)
- `cc_selector` — HDCC's CC selection logic

### Concurrency Control Architecture

Each CC algorithm has two layers:
1. **Row-level manager** — per-row data structure for lock/TS/version tracking (e.g., `Row_hdcc`, `Row_silo`, `Row_calvin`, `Row_mvcc`, `Row_lock`, `Row_ts`, etc.)
2. **Algorithm manager** — transaction-level validation/commit logic (e.g., `hdcc.cpp`, `silo.cpp`, `calvin.cpp`, `maat.cpp`, `tictoc.cpp`, `ssi.cpp`, `wsi.cpp`, `focc.cpp`, `bocc.cpp`, `wkdb.cpp`, `dta.cpp`, `dli.cpp`)

Compile-time `#if CC_ALG == X` guards select which code paths are active. The `row_t` struct uses a `Row_father*` base class for polymorphism across CC algorithms.

### HDCC-Specific Architecture

HDCC is a hybrid approach that selects between Calvin (deterministic) and Silo (optimistic) per-transaction:

1. **CCSelector** (`system/cc_selector.cpp`) — Decides which CC to use for each incoming transaction based on:
   - Multi-partition transactions → Calvin
   - High-conflict shard access → Calvin
   - Low-conflict, single-partition → Silo
   - Also supports a `PRORATE_RATIO` for random Silo assignment
   
2. **Conflict detection** — `CCSelector` tracks per-shard abort counts and classifies shards as high/low conflict based on `LOWER_BOUND`/`UPPER_BOUND` thresholds

3. **Conflict broadcasting** — `ConflictThread` periodically sends per-shard conflict statistics between nodes so all nodes have a global conflict view

4. Thread pool integration — `CALVIN_THREAD_CNT` worker threads are reserved for Calvin transactions; the rest handle Silo transactions

### Storage & Indexing

- `storage/row.h` — Row class with data, key, and a CC row manager pointer
- `storage/table.h` — Table class with an index and row catalog
- `storage/index_hash.h` — Hash index (default)
- `storage/index_btree.h` — B-tree index (used for TPCC)
- `storage/catalog.h` — Global catalog mapping table names to tables

### Networking (Transport)

Uses nanomsg (NN_PAIR pattern) for node-to-node communication. Each pair of nodes has a dedicated socket. Messages have a 12-byte header (receiver ID, sender ID, byte count) followed by data. The `Transport` class manages socket creation, binding, and message send/receive.

### Message Types

Defined in `system/global.h` enum `RemReqType`. Key types:
- `CL_QRY` — Client query to server
- `RTXN` — Forward full transaction to another node
- `RQRY` / `RQRY_RSP` — Remote read request/response
- `RPREPARE` / `RACK_PREP` / `RFIN` / `RACK_FIN` — 2PC messages
- `CALVIN_ACK` — Calvin batch acknowledgment
- `CONF_STAT` — HDCC conflict statistics broadcast

### Code Style

- C++11 standard
- Google code style (`.clang-format`)
- 2-space indent, LF line endings (`.editorconfig`)
- Compile with `-Wall -Werror -g3 -ggdb -O0 -fno-strict-aliasing`
- `make deps` required before first build to generate dependency file in `obj/deps`

### Testing Performance

To test locally with reduced timing:
1. Set `NODE_CNT` to 2, `DONE_TIMER` to `20 * BILLION` (~20s)
2. Create `ifconfig.txt` with 4 entries of `127.0.0.1`
3. Start 2 server nodes then 2 client nodes on different ports per algorithm

The `claude/run_bench.sh` script automates this for SILO, TICTOC, CALVIN, and HDCC.
