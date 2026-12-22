#!/usr/bin/env bash
set -euo pipefail
DBDIR="/home/user/jackal_v4_build/qualification_out/docker_harness_data/out/scratch"
BIN="/home/user/jackal_v4_build/target/release/collector-plugin"
OUT="/home/user/jackal_v4_build/qual_consolidated_out/streaming_jsonl_docker.json"

python3 -c '
import sqlite3
c = sqlite3.connect("file:'"$DBDIR"'/c01_c05_fixture.sqlite3?mode=ro", uri=True)
print("DB_STATS=", c.execute("SELECT COUNT(*), MIN(start_ms), MAX(start_ms) FROM flow_rows").fetchone())
'

RAW=$(docker run --rm \
  --cpus=0.1 \
  --memory=256m \
  --memory-swap=256m \
  --mount "type=bind,source=$DBDIR,target=/db,readonly" \
  --mount "type=bind,source=$BIN,target=/app/collector-plugin,readonly" \
  debian:bookworm-slim \
  bash -lc '
    set -e
    t0=$(date +%s%3N)
    read -r lines words bytes < <(/app/collector-plugin --db /db/c01_c05_fixture.sqlite3 range --lane flow --start-ms 0 --end-ms 9999999999999 --limit 0 --format jsonl 2>/tmp/meta.txt | wc)
    t1=$(date +%s%3N)
    mem_peak=$(cat /sys/fs/cgroup/memory.peak)
    mem_max=$(cat /sys/fs/cgroup/memory.max)
    echo "ELAPSED_MS=$((t1-t0))"
    echo "LINES=$lines"
    echo "BYTES=$bytes"
    echo "MEM_PEAK=$mem_peak"
    echo "MEM_MAX=$mem_max"
    echo "META=$(cat /tmp/meta.txt)"
  ')

echo "$RAW"

python3 -c '
import json, sys
kv = {}
for line in sys.stdin.read().splitlines():
    if "=" in line:
        k, v = line.split("=", 1)
        kv[k] = v
meta = json.loads(kv["META"]) if "META" in kv else {}
res = {
    "schema": "openbot-v4-streaming-jsonl-docker-v1",
    "passed": int(kv["LINES"]) == 82720 and int(kv["MEM_PEAK"]) < 64 * 1024 * 1024,
    "elapsed_ms": int(kv["ELAPSED_MS"]),
    "lines": int(kv["LINES"]),
    "output_bytes": int(kv["BYTES"]),
    "cgroup_memory_peak_bytes": int(kv["MEM_PEAK"]),
    "cgroup_memory_peak_MiB": round(int(kv["MEM_PEAK"]) / (1024 * 1024), 2),
    "cgroup_memory_max_bytes": int(kv["MEM_MAX"]),
    "meta": meta,
}
open("'"$OUT"'", "w").write(json.dumps(res, indent=2))
print(json.dumps(res, indent=2))
' <<< "$RAW"
