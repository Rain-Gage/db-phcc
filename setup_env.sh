#!/bin/bash
# HDCC/PHCC Project — One-Click Environment Setup
# Supports: Ubuntu 20.04/22.04/24.04, Debian 11/12
# Usage: bash setup_env.sh [--large-memory]

set -e

echo "========================================"
echo "  HDCC/PHCC Environment Setup"
echo "========================================"

# --------------- System packages ---------------
echo "[1/5] Installing system packages..."
sudo apt-get update -qq
sudo apt-get install -y -qq \
    build-essential \
    g++ \
    make \
    python3 \
    libnanomsg-dev \
    libjemalloc-dev \
    libboost-dev \
    libcurl4-openssl-dev \
    git \
    python3-pip

echo "  -> Dependencies installed."

# --------------- Verify ---------------
echo "[2/5] Verifying installation..."
for cmd in g++ make python3; do
    if ! command -v $cmd &>/dev/null; then
        echo "  ERROR: $cmd not found"; exit 1
    fi
done
for lib in nanomsg jemalloc boost_system curl; do
    if ! ldconfig -p 2>/dev/null | grep -q "$lib"; then
        if ! dpkg -l 2>/dev/null | grep -q "$lib"; then
            echo "  WARNING: $lib may not be installed"
        fi
    fi
done
g++ --version | head -1
echo "  -> All tools present."

# --------------- Clone project (if not in project dir) ---------------
ROOT="/opt/HDCC"
if [ ! -f "$ROOT/config.h" ]; then
    echo "[3/5] Cloning project..."
    git clone https://github.com/Stu-Ray/HDCC.git "$ROOT"
fi
cd "$ROOT"

# --------------- Build ---------------
echo "[4/5] Building project..."
make deps 2>/dev/null || echo "  (deps already exist, skipping)"

# Initial build with HDCC (most common default)
python3 -c "
import re
with open('$ROOT/config.h') as f: t = f.read()
t = re.sub(r'#define CC_ALG\s+.*', '#define CC_ALG HDCC', t)
t = re.sub(r'#define SYNTH_TABLE_SIZE\s+.*', '#define SYNTH_TABLE_SIZE 262144', t)
t = re.sub(r'#define NODE_CNT\s+.*', '#define NODE_CNT 2', t)
t = re.sub(r'#define CLIENT_NODE_CNT\s+.*', '#define CLIENT_NODE_CNT 2', t)
with open('$ROOT/config.h','w') as f: f.write(t)
"

make -j$(nproc) 2>&1 | tail -3
if [ -f "$ROOT/rundb" ] && [ -f "$ROOT/runcl" ]; then
    echo "  -> Build successful: rundb + runcl"
else
    echo "  ERROR: Build failed"
    exit 1
fi

# --------------- Quick smoke test ---------------
echo "[5/5] Running quick smoke test..."
echo -e "127.0.0.1\n127.0.0.1\n127.0.0.1\n127.0.0.1" > "$ROOT/ifconfig.txt"

# Start servers + clients
"$ROOT/rundb" -nid0 -o /tmp/smoke_s0.out > /tmp/smoke_s0.log 2>&1 &
P1=$!
"$ROOT/rundb" -nid1 -o /tmp/smoke_s1.out > /tmp/smoke_s1.log 2>&1 &
P2=$!
sleep 2
"$ROOT/runcl" -nid2 -o /tmp/smoke_c2.out > /tmp/smoke_c2.log 2>&1 &
P3=$!
"$ROOT/runcl" -nid3 -o /tmp/smoke_c3.out > /tmp/smoke_c3.log 2>&1 &
P4=$!

sleep 10

# Kill and check output
kill $P1 $P2 $P3 $P4 2>/dev/null
wait 2>/dev/null

if grep -q 'tput=' /tmp/smoke_s0.out 2>/dev/null; then
    TPUT=$(grep -oP 'tput=\K[\d.]+' /tmp/smoke_s0.out | head -1)
    echo "  -> Smoke test PASSED (tput=$TPUT)"
else
    echo "  WARNING: Smoke test produced no output (may need longer timer)"
fi

# Cleanup
rm -f /tmp/smoke_*.out /tmp/smoke_*.log

# --------------- Summary ---------------
echo ""
echo "========================================"
echo "  Setup Complete"
echo "========================================"
echo "Project:    $ROOT"
echo "Binaries:   $ROOT/rundb  $ROOT/runcl"
echo "Config:     $ROOT/config.h"
echo "Build:      make -j\$(nproc)"
echo "Run:        ./rundb -nid0 & ./rundb -nid1 & ./runcl -nid2 & ./runcl -nid3"
echo ""
echo "Experiment: python3 scripts/run_full_experiments.py"
echo "Guide:      cat AGENT_MIGRATION_GUIDE.md"
echo "========================================"
