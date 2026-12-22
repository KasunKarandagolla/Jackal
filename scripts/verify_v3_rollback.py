"""Verify Python V3 `jackal/collector_client.py` can decode, validate, and ingest
a V4-generated single-part `minute-*.jsonl.gz` segment (rollback safety check).
"""
import json
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "jackal"))
import collector_client as v3


def main() -> None:
    meta_path = Path(sys.argv[1])
    out_json = Path(sys.argv[2]) if len(sys.argv) > 2 else None
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    seg_path = meta_path.parent / meta["id"]
    data = seg_path.read_bytes()
    entry = {
        "id": meta["id"],
        "start_ms": meta["start_ms"],
        "sha256": meta["sha256"],
        "bytes": len(data),
    }
    with tempfile.TemporaryDirectory() as td:
        db = v3.open_db(str(Path(td) / "v3_rollback.sqlite3"))
        try:
            n = v3.ingest(db, 1, meta["boot_id"], meta["lane"], entry, data, {"BTCUSDT"})
            rc = db.execute("SELECT COUNT(*) FROM receipts").fetchone()[0]
            rows = db.execute("SELECT COUNT(*) FROM rows").fetchone()[0]
            integrity = db.execute("PRAGMA integrity_check").fetchone()[0]
        finally:
            db.close()

    res = {
        "schema": "openbot-v3-rollback-verify-v1",
        "passed": n == 1 and rc == 1 and rows == 1 and integrity == "ok",
        "segment_id": meta["id"],
        "segment_bytes": len(data),
        "rows_ingested": n,
        "receipts": rc,
        "rows": rows,
        "integrity_check": integrity,
        "scope": "Single-part V4 segment named with V3 minute-*.jsonl.gz format containing V4 optional JSON fields.",
    }
    text = json.dumps(res, indent=2)
    if out_json:
        out_json.write_text(text, encoding="utf-8")
    print(text)
    if not res["passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
