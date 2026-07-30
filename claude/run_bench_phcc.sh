#!/bin/bash
# PHCC benchmark runner — compares PHCC with HDCC baseline on YCSB and TPCC.
# TPCC uses NEWORDER + PAYMENT only (TXN_TYPE != TPCC_ALL).
# Uses 2 server nodes + 2 client nodes, all on localhost.

set -e
ROOT=/opt/HDCC
cd "$ROOT"

# Algorithm list for comparison
ALGOS=("HDCC" "PHCC")
RESULT_DIR="$ROOT/claude/phcc_results"
LOG_DIR="$ROOT/claude/phcc_logs"
CFG_DIR="$ROOT/claude/phcc_configs"
mkdir -p "$RESULT_DIR" "$LOG_DIR" "$CFG_DIR"

# --- Helpers ---

set_define() {
    local key="$1" val="$2" file="$ROOT/config.h"
    python3 - "$key" "$val" "$file" <<'PY'
import sys, re
key, val, path = sys.argv[1], sys.argv[2], sys.argv[3]
with open(path) as f:
    text = f.read()
pattern = re.compile(r'^(#define\s+' + re.escape(key) + r')\s+[^\n]*$', re.MULTILINE)
new_text, n = pattern.subn(r'\1 ' + val, text, count=1)
if n == 0:
    sys.exit("key not found: " + key)
with open(path, 'w') as f:
    f.write(new_text)
PY
}

run_test() {
    local name="$1"
    echo "========================="
    echo "  $name"
    echo "========================="

    if ! make clean >/dev/null 2>&1; then true; fi
    if ! make -j8 > "$LOG_DIR/build_${name}.log" 2>&1; then
        echo "BUILD FAILED for $name — see $LOG_DIR/build_${name}.log"
        tail -20 "$LOG_DIR/build_${name}.log"
        return 1
    fi

    echo "  Running $name (2 servers + 2 clients)..."
    pids=()
    for nid in 0 1; do
        "$ROOT/rundb" -nid${nid} -o "$RESULT_DIR/${name}_db_${nid}.out" \
            > "$LOG_DIR/${name}_db_${nid}.log" 2>&1 &
        pids+=($!)
    done
    sleep 1
    for nid in 2 3; do
        "$ROOT/runcl" -nid${nid} -o "$RESULT_DIR/${name}_cl_${nid}.out" \
            > "$LOG_DIR/${name}_cl_${nid}.log" 2>&1 &
        pids+=($!)
    done

    HARD_TIMEOUT=120
    SECS=0
    while [ $SECS -lt $HARD_TIMEOUT ]; do
        running=0
        for p in "${pids[@]}"; do
            if kill -0 "$p" 2>/dev/null; then running=$((running+1)); fi
        done
        if [ $running -eq 0 ]; then break; fi
        sleep 2
        SECS=$((SECS+2))
    done
    for p in "${pids[@]}"; do
        kill -9 "$p" 2>/dev/null || true
    done
    wait 2>/dev/null || true
    sleep 2
    echo "  $name done"
}

extract_tput() {
    local outfile="$1"
    if [ -f "$outfile" ]; then
        grep -oP 'tput\s*=\s*\K[\d.]+' "$outfile" | head -1
    else
        echo "0"
    fi
}

# ================================================================
# Common config
# ================================================================
common_config() {
    set_define NODE_CNT 2
    set_define THREAD_CNT 4
    set_define REM_THREAD_CNT 2
    set_define SEND_THREAD_CNT 2
    set_define CLIENT_THREAD_CNT 4
    set_define CLIENT_REM_THREAD_CNT 2
    set_define CLIENT_SEND_THREAD_CNT 2
    set_define MAX_TXN_IN_FLIGHT 5000
    set_define DONE_TIMER "20 * BILLION"
    set_define WARMUP_TIMER "5 * BILLION"
    set_define SEQ_BATCH_TIMER "5 * MILLION"
    set_define TPORT_TYPE tcp
    set_define SEED 12345   # Deterministic: same transactions every run

    # ifconfig.txt needs NODE_CNT + CLIENT_NODE_CNT = 4 entries
    cat > "$ROOT/ifconfig.txt" <<'EOF'
127.0.0.1
127.0.0.1
127.0.0.1
127.0.0.1
EOF
}

# ================================================================
# Experiment 1: YCSB — PHCC vs HDCC baseline
# ================================================================
ycsb_experiment() {
    echo ""
    echo "######################################"
    echo "#  YCSB Experiment:  PHCC vs HDCC"
    echo "######################################"

    common_config
    set_define WORKLOAD YCSB
    set_define ZIPF_THETA 0.6
    set_define MPR 0.2
    set_define SYNTH_TABLE_SIZE "1048576*2"

    for ALGO in "${ALGOS[@]}"; do
        set_define CC_ALG "$ALGO"

        case "$ALGO" in
            HDCC) PORT=18000 ;;
            PHCC) PORT=18400 ;;
        esac
        set_define TPORT_PORT "$PORT"

        cp "$ROOT/config.h" "$CFG_DIR/config_ycsb_${ALGO}.h"
        run_test "ycsb_${ALGO}"
    done

    echo ""
    echo "--- YCSB Results ---"
    for ALGO in "${ALGOS[@]}"; do
        tput0=$(extract_tput "$RESULT_DIR/ycsb_${ALGO}_db_0.out")
        tput1=$(extract_tput "$RESULT_DIR/ycsb_${ALGO}_db_1.out")
        sum_tput=$(echo "$tput0 + $tput1" | bc -l 2>/dev/null)
        echo "  $ALGO:  db0_tput=$tput0  db1_tput=$tput1  total=$sum_tput"
    done
}

# ================================================================
# Experiment 2: YCSB MPR sweep
# ================================================================
ycsb_mpr_experiment() {
    echo ""
    echo "######################################"
    echo "#  YCSB MPR Sweep: PHCC"
    echo "######################################"

    common_config
    set_define WORKLOAD YCSB
    set_define CC_ALG PHCC
    set_define ZIPF_THETA 0.6
    set_define SYNTH_TABLE_SIZE "1048576*2"
    set_define TPORT_PORT 18400

    for MPR in 0 0.1 0.2 0.5 0.8 1.0; do
        set_define MPR "$MPR"
        cp "$ROOT/config.h" "$CFG_DIR/config_ycsb_mpr_${MPR}.h"
        run_test "ycsb_phcc_mpr_${MPR}"
    done

    echo ""
    echo "--- YCSB MPR Sweep Results ---"
    for MPR in 0 0.1 0.2 0.5 0.8 1.0; do
        tput0=$(extract_tput "$RESULT_DIR/ycsb_phcc_mpr_${MPR}_db_0.out")
        tput1=$(extract_tput "$RESULT_DIR/ycsb_phcc_mpr_${MPR}_db_1.out")
        echo "  MPR=$MPR:  db0=$tput0  db1=$tput1"
    done
}

# ================================================================
# Experiment 3: YCSB Declared Ratio sweep
# ================================================================
ycsb_declared_experiment() {
    echo ""
    echo "######################################"
    echo "#  YCSB Declared Ratio Sweep: PHCC"
    echo "######################################"

    common_config
    set_define WORKLOAD YCSB
    set_define CC_ALG PHCC
    set_define ZIPF_THETA 0.6
    set_define MPR 0.2
    set_define SYNTH_TABLE_SIZE "1048576*2"
    set_define TPORT_PORT 18400

    for RATIO in 0 0.1 0.3 0.5 0.7 1.0; do
        set_define DECLARED_TXN_RATIO "$RATIO"
        cp "$ROOT/config.h" "$CFG_DIR/config_ycsb_ratio_${RATIO}.h"
        run_test "ycsb_phcc_ratio_${RATIO}"
    done

    echo ""
    echo "--- YCSB Declared Ratio Sweep Results ---"
    for RATIO in 0 0.1 0.3 0.5 0.7 1.0; do
        tput0=$(extract_tput "$RESULT_DIR/ycsb_phcc_ratio_${RATIO}_db_0.out")
        tput1=$(extract_tput "$RESULT_DIR/ycsb_phcc_ratio_${RATIO}_db_1.out")
        echo "  RATIO=$RATIO:  db0=$tput0  db1=$tput1"
    done
}

# ================================================================
# Experiment 4: TPCC — PHCC vs HDCC (NEWORDER+PAYMENT only)
# ================================================================
tpcc_experiment() {
    echo ""
    echo "######################################"
    echo "#  TPCC Experiment: PHCC vs HDCC"
    echo "#  (NEWORDER + PAYMENT only)"
    echo "######################################"

    common_config
    set_define WORKLOAD TPCC
    # TXN_TYPE != TPCC_ALL → only PAYMENT + NEW_ORDER
    set_define TXN_TYPE "TPCC_DIST"
    set_define PERC_PAYMENT 0.5
    set_define MPR 0.2
    set_define MAX_ITEMS_SMALL 10000
    set_define CUST_PER_DIST_SMALL 2000

    for ALGO in "${ALGOS[@]}"; do
        set_define CC_ALG "$ALGO"

        case "$ALGO" in
            HDCC) PORT=18000 ;;
            PHCC) PORT=18400 ;;
        esac
        set_define TPORT_PORT "$PORT"

        cp "$ROOT/config.h" "$CFG_DIR/config_tpcc_${ALGO}.h"
        run_test "tpcc_${ALGO}"
    done

    echo ""
    echo "--- TPCC Results ---"
    for ALGO in "${ALGOS[@]}"; do
        tput0=$(extract_tput "$RESULT_DIR/tpcc_${ALGO}_db_0.out")
        tput1=$(extract_tput "$RESULT_DIR/tpcc_${ALGO}_db_1.out")
        sum_tput=$(echo "$tput0 + $tput1" | bc -l 2>/dev/null)
        echo "  $ALGO:  db0_tput=$tput0  db1_tput=$tput1  total=$sum_tput"
    done
}

# ================================================================
# Experiment 5: TPCC Warehouse & MPR sweep
# ================================================================
tpcc_warehouse_experiment() {
    echo ""
    echo "######################################"
    echo "#  TPCC Warehouse Sweep: PHCC"
    echo "#  (NEWORDER + PAYMENT only)"
    echo "######################################"

    set_define WORKLOAD TPCC
    set_define TXN_TYPE "TPCC_DIST"
    set_define CC_ALG PHCC
    set_define THREAD_CNT 4
    set_define REM_THREAD_CNT 2
    set_define SEND_THREAD_CNT 2
    set_define CLIENT_THREAD_CNT 4
    set_define CLIENT_REM_THREAD_CNT 2
    set_define CLIENT_SEND_THREAD_CNT 2
    set_define MAX_TXN_IN_FLIGHT 5000
    set_define DONE_TIMER "20 * BILLION"
    set_define WARMUP_TIMER "5 * BILLION"
    set_define SEQ_BATCH_TIMER "5 * MILLION"
    set_define TPORT_TYPE tcp
    set_define PERC_PAYMENT 0.5
    set_define MPR 0.2
    set_define MAX_ITEMS_SMALL 10000
    set_define CUST_PER_DIST_SMALL 2000
    set_define TPORT_PORT 18400

    for WH in 1 2 4 8; do
        set_define NODE_CNT "$WH"
        set_define CLIENT_NODE_CNT "$WH"
        set_define NUM_WH "$WH"
        # ifconfig: WH servers + WH clients
        true > "$ROOT/ifconfig.txt"
        for i in $(seq 1 $((WH * 2))); do
            echo "127.0.0.1" >> "$ROOT/ifconfig.txt"
        done

        cp "$ROOT/config.h" "$CFG_DIR/config_tpcc_wh_${WH}.h"
        run_test "tpcc_phcc_wh_${WH}"
    done

    echo ""
    echo "--- TPCC Warehouse Sweep Results ---"
    for WH in 1 2 4 8; do
        tput_sum=0
        for i in $(seq 0 $((WH - 1))); do
            tput_val=$(extract_tput "$RESULT_DIR/tpcc_phcc_wh_${WH}_db_${i}.out")
            tput_sum=$(echo "$tput_sum + $tput_val" | bc -l 2>/dev/null)
        done
        echo "  WH=$WH NODE=$WH:  total_tput=$tput_sum"
    done
}

# ================================================================
# Main
# ================================================================

echo "PHCC Benchmark Runner"
echo "===================="
echo "Results: $RESULT_DIR"
echo "Logs:    $LOG_DIR"
echo ""

# Run experiments
ycsb_experiment
ycsb_mpr_experiment
ycsb_declared_experiment
tpcc_experiment
tpcc_warehouse_experiment

echo ""
echo "All runs complete. Results in $RESULT_DIR"
echo "Full config snapshots in $CFG_DIR"
