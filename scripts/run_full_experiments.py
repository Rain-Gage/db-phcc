#!/usr/bin/env python3
"""Checkpoint-based experiment runner for HDCC full experiment suite.

Usage:
  python3 scripts/run_full_experiments.py                     # default run
  python3 scripts/run_full_experiments.py --force-rerun       # re-run all
  python3 scripts/run_full_experiments.py --workload YCSB     # single workload
  python3 scripts/run_full_experiments.py --protocol HDCC     # single protocol
  python3 scripts/run_full_experiments.py --config-id 42      # single config
  python3 scripts/run_full_experiments.py --config-id 42 --run-id 3  # single run
"""

import subprocess, time, re, os, json, csv, argparse, sys, shutil
from datetime import datetime
from collections import defaultdict

ROOT = "/opt/HDCC"
OUT_BASE = f"{ROOT}/results/latest_full_experiment"
STATE_FILE = f"{OUT_BASE}/states/experiment_state.json"
MATRIX_FILE = f"{OUT_BASE}/experiment_matrix.csv"
LOCK_FILE = f"{ROOT}/.experiment.lock"

# Protocol mapping
PROTO_ALG = {
    'HDCC': 29, 'PHCC_PM1': 32, 'PHCC_PM2': 32, 'SNAPPER': 30,
    'CALVIN': 10, 'SILO': 27, 'TICTOC': 14, 'SSI': 17,
    'WAIT_DIE': 2, 'ARIA': 31, 'MAAT': 11, 'NO_WAIT': 1,
}

def set_define(key, val):
    """Replace a #define KEY value in config.h"""
    p = f"{ROOT}/config.h"
    with open(p) as f: content = f.read()
    pat = r'^(#define\s+' + re.escape(key) + r')\s+[^\n]*$'
    content, n = re.subn(pat, r'\1 ' + str(val), content, flags=re.MULTILINE, count=1)
    if n == 0:
        content += f"\n#define {key} {val}\n"
    with open(p, "w") as f: f.write(content)

def load_state():
    """Load experiment state, create if missing"""
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE) as f:
            return json.load(f)
    return {"configs": {}, "meta": {"created": str(datetime.now()), "version": "1.0"}}

def save_state(state):
    os.makedirs(os.path.dirname(STATE_FILE), exist_ok=True)
    with open(STATE_FILE, "w") as f:
        json.dump(state, f, indent=2)

def load_matrix(path=MATRIX_FILE):
    with open(path) as f:
        return list(csv.DictReader(f))

def run_single_config(cfg, state, force=False):
    cid = cfg['config_id']
    proto = cfg['protocol']
    workload = cfg['workload']
    expected = int(cfg.get('repeat_times', 3))
    thr = cfg.get('thread_count', cfg.get('threads', '4'))
    
    if cid not in state['configs']:
        state['configs'][cid] = {"status": "pending", "runs": {}}

    config_state = state['configs'][cid]
    if config_state['status'] == 'success' and not force:
        return True  # already completed

    config_state['status'] = 'running'
    save_state(state)

    alg = PROTO_ALG.get(proto, proto)
    pm_mode = '1' if 'PM1' in proto else ('2' if 'PM2' in proto else 'N/A')
    proto_base = proto.replace('_PM1','').replace('_PM2','')
    
    mpr = cfg.get('mpr', '1.0')
    rw = cfg.get('known_rw_ratio', cfg.get('known_ratio', '0.5'))
    wh = cfg.get('warehouse_count', cfg.get('wh', 'N/A'))
    svr = int(cfg.get('server_nodes', 2))
    cl = int(cfg.get('client_nodes', 2))

    for run_id in range(1, expected + 1):
        rid = str(run_id)
        run_meta = config_state['runs'].get(rid, {})
        
        if run_meta.get('status') == 'success' and not force:
            continue
        if run_meta.get('retry_count', 0) >= 3 and not force:
            continue

        run_meta['retry_count'] = run_meta.get('retry_count', 0) + 1
        run_meta['status'] = 'running'
        run_meta['start_time'] = str(datetime.now())
        config_state['runs'][rid] = run_meta
        save_state(state)

        # Configure
        set_define("CC_ALG", str(alg))
        set_define("WORKLOAD", workload)
        set_define("MPR", str(mpr))
        set_define("NODE_CNT", str(svr))
        set_define("CLIENT_NODE_CNT", str(cl))
        set_define("PART_CNT", str(svr))
        set_define("THREAD_CNT", thr)
        set_define("DONE_TIMER", "5 * BILLION")
        set_define("WARMUP_TIMER", "1 * BILLION")
        set_define("SEED", str(12345 + int(cid)*100 + run_id))
        set_define("TPORT_PORT", str(35000 + int(cid)*10 + run_id))
        
        if workload == "TPCC":
            set_define("TXN_TYPE", "TPCC_DIST")
            set_define("NUM_WH", str(wh))
            set_define("GEN_BY_MPR", "true")
        if rw != "N/A":
            set_define("DECLARED_TXN_RATIO", str(rw))
        if pm_mode != "N/A":
            set_define("PHCC_PREDICTION_MODE", pm_mode)
        if proto_base == "PHCC":
            set_define("PHCC_MARKOV_ENABLE", "1")

        # Force rebuild PHCC-specific objects if switching to PHCC
        if proto_base == "PHCC":
            os.system(f"rm -f {ROOT}/obj/markov_predictor.o {ROOT}/obj/phcc_selector.o {ROOT}/obj/phcc.o 2>/dev/null")
        # Build
        r = subprocess.run(["make", "-j8"], cwd=ROOT,
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if r.returncode != 0:
            run_meta['status'] = 'failed'
            run_meta['error'] = 'build_failed'
            config_state['runs'][rid] = run_meta
            continue

        # Run
        out_dir = f"{OUT_BASE}/raw/{workload.lower()}/{proto.replace('_PM','pm')}/cfg_{cid}/run_{rid}"
        os.makedirs(out_dir, exist_ok=True)

        # Save config snapshot
        with open(f"{ROOT}/config.h") as f:
            cfg_content = f.read()
        with open(f"{out_dir}/config_snapshot.h", "w") as f:
            f.write(cfg_content)

        total_nodes = svr + cl
        with open(f"{ROOT}/ifconfig.txt", "w") as f:
            f.write("\n".join(["127.0.0.1"] * total_nodes) + "\n")

        procs = []
        for nid in range(svr):
            p = subprocess.Popen(
                f"./rundb -nid{nid} -o {out_dir}/server_{nid}.out",
                shell=True, cwd=ROOT,
                stdout=open(f"{out_dir}/server_{nid}.stdout", "w"),
                stderr=open(f"{out_dir}/server_{nid}.stderr", "w"))
            procs.append(('s', nid, p))
        time.sleep(3)
        for nid in range(svr, total_nodes):
            p = subprocess.Popen(
                f"./runcl -nid{nid} -o {out_dir}/client_{nid}.out",
                shell=True, cwd=ROOT,
                stdout=open(f"{out_dir}/client_{nid}.stdout", "w"),
                stderr=open(f"{out_dir}/client_{nid}.stderr", "w"))
            procs.append(('c', nid, p))
        time.sleep(15)
        for _, _, p in procs:
            if p.poll() is None: p.kill(); p.wait()
        os.system('pkill -9 rundb 2>/dev/null; pkill -9 runcl 2>/dev/null; sleep 1')

        # Extract comprehensive metrics from all server nodes
        valid = True; errors = []; all_metrics = {}
        for nid in range(svr):
            fn = f"{out_dir}/server_{nid}.out"
            if not os.path.exists(fn):
                valid = False; errors.append(f"server_{nid} output missing"); continue
            with open(fn) as f: c = f.read()
            if 'assert' in c.lower() or 'Aborted' in c:
                valid = False; errors.append(f"server_{nid} crashed")
            # Extract all key=value pairs from [summary] line
            metrics = {}
            for pattern in [r'\[summary\]\s+(.*)', r'\[prog\]\s+(.*)']:
                m = re.search(pattern, c)
                if m:
                    pairs = re.findall(r'(\w[\w._]*)=([^,\n]+)', m.group(1))
                    for k, v in pairs:
                        try: metrics[k] = float(v)
                        except: pass
            if not metrics.get('tput') or not metrics.get('txn_cnt'):
                valid = False; errors.append(f"server_{nid} zero output")
            if metrics:
                all_metrics[f"server_{nid}"] = {k: round(v, 2) if isinstance(v, float) else v for k, v in metrics.items()}

        # Aggregate metrics across nodes
        aggregated = {'total_tput': 0, 'total_txn': 0, 'total_commit': 0, 'total_abort': 0,
                      'total_local': 0, 'total_remote': 0, 'total_single': 0, 'total_multi': 0,
                      'total_conflict': 0, 'avg_latency_50': 0, 'avg_latency_95': 0, 'avg_latency_99': 0}
        node_count = 0
        for nid in range(svr):
            m = all_metrics.get(f"server_{nid}", {})
            if not m: continue
            node_count += 1
            aggregated['total_tput'] += m.get('tput', 0)
            aggregated['total_txn'] += m.get('txn_cnt', 0)
            aggregated['total_commit'] += m.get('total_txn_commit_cnt', 0)
            aggregated['total_abort'] += m.get('total_txn_abort_cnt', 0)
            aggregated['total_local'] += m.get('local_txn_cnt', 0)
            aggregated['total_remote'] += m.get('remote_txn_cnt', 0)
            aggregated['total_single'] += m.get('single_part_txn_cnt', 0)
            aggregated['total_multi'] += m.get('multi_part_txn_cnt', 0)
            aggregated['total_conflict'] += m.get('cc_conflict_cnt', 0)
            aggregated['avg_latency_50'] += m.get('lscl50', 0)
            aggregated['avg_latency_95'] += m.get('lscl95', 0)
            aggregated['avg_latency_99'] += m.get('lscl99', 0)
        if node_count > 0:
            for k in ['avg_latency_50', 'avg_latency_95', 'avg_latency_99']:
                aggregated[k] = round(aggregated[k] / node_count, 2)

        run_meta['end_time'] = str(datetime.now())
        run_meta['status'] = 'success' if valid else 'failed'
        if errors: run_meta['errors'] = errors
        run_meta['metrics'] = all_metrics
        run_meta['aggregated'] = {k: round(v, 2) if isinstance(v, float) else v for k, v in aggregated.items()}
        run_meta['commit_rate'] = round(aggregated['total_commit'] / aggregated['total_txn'] * 100, 2) if aggregated['total_txn'] > 0 else 0
        run_meta['validity_checks'] = {
            'server_logs_exist': node_count > 0,
            'transaction_count_gt_0': aggregated['total_txn'] > 0,
            'no_fatal_error': 'crashed' not in ' '.join(errors),
        }
        config_state['runs'][rid] = run_meta
        save_state(state)

    # Final status
    successes = sum(1 for r in config_state['runs'].values() if r['status'] == 'success')
    if successes == expected:
        config_state['status'] = 'success'
    elif successes > 0:
        config_state['status'] = 'partial'
    else:
        config_state['status'] = 'failed'
    save_state(state)
    return config_state['status'] == 'success'

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--force-rerun', action='store_true')
    parser.add_argument('--workload')
    parser.add_argument('--protocol')
    parser.add_argument('--config-id')
    parser.add_argument('--run-id', type=int)
    args = parser.parse_args()

    if not os.path.exists(MATRIX_FILE):
        print("ERROR: experiment_matrix.csv not found. Run generate_matrix.py first.")
        sys.exit(1)

    # Lock
    if os.path.exists(LOCK_FILE):
        print("Another experiment is running (lock file exists)")
        sys.exit(1)
    open(LOCK_FILE, "w").close()

    try:
        state = load_state()
        matrix = load_matrix()
        force = args.force_rerun

        filtered = matrix
        if args.workload:
            filtered = [c for c in filtered if c['workload'] == args.workload]
        if args.protocol:
            filtered = [c for c in filtered if c['protocol'] == args.protocol]
        if args.config_id:
            filtered = [c for c in filtered if c['config_id'] == args.config_id]

        total = len(filtered)
        for idx, cfg in enumerate(filtered):
            cid = cfg['config_id']
            runs = int(cfg.get('repeat_times', 3))
            print(f"[{idx+1}/{total}] cfg_{cid} {cfg['protocol']} {cfg['workload']} "
                  f"MPR={cfg['mpr']} rw={cfg['known_rw_ratio']}")
            ok = run_single_config(cfg, state, force)
            print(f"  {'OK' if ok else 'FAILED'}")
    finally:
        if os.path.exists(LOCK_FILE): os.remove(LOCK_FILE)
    print("Run complete.")

if __name__ == "__main__":
    main()
