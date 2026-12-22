"""Capture public Binance USD-M exchangeInfo & 4-symbol aggTrades sample (read-only, no keys)."""
import hashlib
import json
import urllib.parse
import urllib.request
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FIX = ROOT / "fixtures"
FIX.mkdir(parents=True, exist_ok=True)

info = json.loads(urllib.request.urlopen("https://fapi.binance.com/fapi/v1/exchangeInfo", timeout=20).read())
rows = [
    s for s in info["symbols"]
    if s["status"] == "TRADING"
    and s["contractType"] == "PERPETUAL"
    and s["quoteAsset"] == "USDT"
    and s["marginAsset"] == "USDT"
]
rows.sort(key=lambda x: x["symbol"])

def shard_for(sym: str) -> int:
    return hashlib.sha256(sym.encode("utf-8")).digest()[7] & 1

slim = {
    "symbols": [
        {
            "symbol": s["symbol"],
            "status": s["status"],
            "contractType": s["contractType"],
            "quoteAsset": s["quoteAsset"],
            "marginAsset": s["marginAsset"],
            "pricePrecision": s["pricePrecision"],
            "quantityPrecision": s["quantityPrecision"],
            "filters": [f for f in s["filters"] if f["filterType"] in ("PRICE_FILTER", "LOT_SIZE")],
        }
        for s in rows
    ]
}
(FIX / "real_exchange_info_517.json").write_text(json.dumps(slim, ensure_ascii=False), encoding="utf-8")

s0 = [s["symbol"] for s in rows if shard_for(s["symbol"]) == 0]
s1 = [s["symbol"] for s in rows if shard_for(s["symbol"]) == 1]

def sig_dec(v: str) -> int:
    return len(v.split(".")[1].rstrip("0")) if "." in v else 0

diff_count = sum(
    1 for s in rows
    if s["pricePrecision"] != sig_dec(next(f["tickSize"] for f in s["filters"] if f["filterType"] == "PRICE_FILTER"))
)

focus = ["AGTUSDT", "BRUSDT", "QUSDT", "\u5e01\u5b89\u4eba\u751fUSDT", "BTCUSDT", "ETHUSDT", "MEMEUSDT"]
details = {}
for sym in focus:
    m = [s for s in rows if s["symbol"] == sym]
    if not m:
        continue
    s = m[0]
    pf = next(f for f in s["filters"] if f["filterType"] == "PRICE_FILTER")
    lf = next(f for f in s["filters"] if f["filterType"] == "LOT_SIZE")
    details[sym] = {
        "shard": shard_for(sym),
        "pricePrecision": s["pricePrecision"],
        "tickSize": pf["tickSize"],
        "tick_sig_decimals": sig_dec(pf["tickSize"]),
        "quantityPrecision": s["quantityPrecision"],
        "stepSize": lf["stepSize"],
    }

samples = {}
for sym in ["AGTUSDT", "BRUSDT", "QUSDT", "\u5e01\u5b89\u4eba\u751fUSDT"]:
    if sym not in details:
        continue
    tick = Decimal(details[sym]["tickSize"])
    url = "https://fapi.binance.com/fapi/v1/aggTrades?limit=1000&symbol=" + urllib.parse.quote(sym)
    trades = json.loads(urllib.request.urlopen(url, timeout=20).read())
    off = [t for t in trades if (Decimal(t["p"]) % tick) != 0]
    on = [t for t in trades if (Decimal(t["p"]) % tick) == 0]
    # Retain compact representative sample (up to 5 on-tick + up to 10 off-tick)
    samples[sym] = {
        "sample_size": len(trades),
        "off_order_tick_count": len(off),
        "on_order_tick_sample": on[:5],
        "off_order_tick_sample": off[:10],
    }

(FIX / "real_four_symbols_aggtrades.json").write_text(json.dumps(samples, ensure_ascii=False, indent=2), encoding="utf-8")

summary = {
    "total_eligible": len(rows),
    "shard0_count": len(s0),
    "shard1_count": len(s1),
    "btcusdt_shard": shard_for("BTCUSDT"),
    "ethusdt_shard": shard_for("ETHUSDT"),
    "price_precision_gt_tick_count": diff_count,
    "max_price_precision": max(s["pricePrecision"] for s in rows),
    "focus_symbols": details,
    "aggtrade_off_tick_counts": {k: {"n": v["sample_size"], "off_tick": v["off_order_tick_count"]} for k, v in samples.items()},
}
print(json.dumps(summary, ensure_ascii=False, indent=2))
