#!/usr/bin/env python3
"""Parse all experiment output files into unified CSVs."""
import re, os, json, csv, glob, sys

ROOT="/opt/HDCC"
BASE=f"{ROOT}/results/latest_full_experiment"
RAW=f"{BASE}/raw"
PARSED=f"{BASE}/parsed"
os.makedirs(PARSED, exist_ok=True)

def parse_server_out(path):
    """Parse a server .out file extracting all key=value pairs"""
    with open(path) as f: content = f.read()
    if not content: return {}
    result = {'file': path}
    # Main summary line
    for pattern in [r'\[summary\]\s+(.*)', r'\[prog\]\s+(.*)']:
        m = re.search(pattern, content)
        if m:
            pairs = re.findall(r'(\w[\w._]*)=([^,\n]+)', m.group(1))
            for k, v in pairs:
                try: result[k] = float(v)
                except: result[k] = v
            break
    return result

def parse_all():
    all_rows = []
    for kind in ['ycsb','tpcc']:
        raw_kind = f"{RAW}/{kind}"
        if not os.path.exists(raw_kind): continue
        for proto_dir in sorted(os.listdir(raw_kind)):
            proto_path = f"{raw_kind}/{proto_dir}"
            if not os.path.isdir(proto_path): continue
            for cfg_dir in sorted(os.listdir(proto_path)):
                cfg_path = f"{proto_path}/{cfg_dir}"
                match = re.match(r'cfg_(\d+)', cfg_dir)
                if not match: continue
                cid = match.group(1)
                for run_dir in sorted(os.listdir(cfg_path)):
                    run_path = f"{cfg_path}/{run_dir}"
                    match2 = re.match(r'run_(\d+)', run_dir)
                    if not match2: continue
                    rid = match2.group(1)
                    for nid in range(4):
                        fn = f"{run_path}/server_{nid}.out"
                        if os.path.exists(fn):
                            data = parse_server_out(fn)
                            data['config_id'] = cid
                            data['run_id'] = rid
                            data['node_id'] = nid
                            data['node_type'] = 'server'
                            data['workload'] = kind.upper()
                            data['protocol'] = proto_dir
                            all_rows.append(data)

    if all_rows:
        keys = sorted(set().union(*(d.keys() for d in all_rows)))
        path = f"{PARSED}/all_parsed_runs.csv"
        with open(path, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=keys); w.writeheader(); w.writerows(all_rows)
        print(f"Parsed {len(all_rows)} runs → {path}")
        return len(all_rows)
    print("No data to parse")
    return 0

if __name__ == "__main__":
    parse_all()
