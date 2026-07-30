#!/bin/bash
# Performance benchmark runner for SILO, TICTOC, CALVIN, HDCC.
# Uses 2 server nodes + 2 client nodes, all on localhost.

set -e
ROOT=/opt/HDCC
cd "$ROOT"

ALGOS=("SILO" "TICTOC" "CALVIN" "HDCC")
RESULTS="$ROOT/claude/results"
LOGS="$ROOT/claude/logs"
CFGSAV="$ROOT/claude/configs"
mkdir -p "$RESULTS" "$LOGS" "$CFGSAV"

# ifconfig.txt needs g_total_node_cnt = NODE_CNT + CLIENT_NODE_CNT = 4 entries (REPLICA_CNT=0)
cat > "$ROOT/ifconfig.txt" <<EOF
127.0.0.1
127.0.0.1
127.0.0.1
127.0.0.1
EOF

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

# Tune for short, repeatable single-host run
set_define NODE_CNT 2
set_define THREAD_CNT 4
set_define REM_THREAD_CNT 2
set_define SEND_THREAD_CNT 2
set_define CLIENT_THREAD_CNT 4
set_define CLIENT_REM_THREAD_CNT 2
set_define CLIENT_SEND_THREAD_CNT 2
set_define MAX_TXN_IN_FLIGHT 5000
set_define WORKLOAD YCSB
set_define ZIPF_THETA 0.6
set_define MPR 0.2
set_define DONE_TIMER "20 * BILLION"
set_define WARMUP_TIMER "5 * BILLION"
set_define SEQ_BATCH_TIMER "5 * MILLION"
set_define SYNTH_TABLE_SIZE "1048576*2"
set_define TPORT_TYPE tcp

for ALGO in "${ALGOS[@]}"; do
    echo "========================="
    echo "  Building $ALGO"
    echo "========================="
    set_define CC_ALG "$ALGO"
    cp "$ROOT/config.h" "$CFGSAV/config_${ALGO}.h"

    case "$ALGO" in
        SILO)   PORT=18000 ;;
        TICTOC) PORT=18100 ;;
        CALVIN) PORT=18200 ;;
        HDCC)   PORT=18300 ;;
    esac
    set_define TPORT_PORT "$PORT"

    make clean >/dev/null 2>&1
    if ! make -j8 > "$LOGS/build_${ALGO}.log" 2>&1; then
        echo "BUILD FAILED for $ALGO — see $LOGS/build_${ALGO}.log"
        tail -20 "$LOGS/build_${ALGO}.log"
        continue
    fi

    echo "  Running $ALGO (2 servers + 2 clients on localhost)..."
    pids=()
    for nid in 0 1; do
        "$ROOT/rundb" -nid${nid} -o "$RESULTS/${ALGO}_db_${nid}.out" \
            > "$LOGS/${ALGO}_db_${nid}.log" 2>&1 &
        pids+=($!)
    done
    for nid in 2 3; do
        "$ROOT/runcl" -nid${nid} -o "$RESULTS/${ALGO}_cl_${nid}.out" \
            > "$LOGS/${ALGO}_cl_${nid}.log" 2>&1 &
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
    echo "  $ALGO done"
done

echo
echo "All runs complete. Results in $RESULTS"
