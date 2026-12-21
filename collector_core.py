"""Deterministic USD-M public-market-data helpers. No account or order APIs."""
from decimal import Decimal, InvalidOperation

class BookGap(ValueError):
    pass

def level_rows(rows):
    out = []
    for p, q in rows:
        p, q = Decimal(str(p)), Decimal(str(q))
        if not p.is_finite() or not q.is_finite() or p <= 0 or q < 0:
            raise ValueError("invalid book level")
        out.append((p, q))
    return out

class LocalBook:
    """Binance USD-M snapshot/diff synchronization. Discard on any gap."""
    def __init__(self):
        self.bids, self.asks = {}, {}
        self.last = None
        self.synced = False

    def snapshot(self, data):
        self.bids = dict(level_rows(data["bids"]))
        self.asks = dict(level_rows(data["asks"]))
        self.last = int(data["lastUpdateId"])
        self.synced = False

    def apply(self, event):
        if self.last is None:
            raise BookGap("no snapshot")
        first, final = int(event["U"]), int(event["u"])
        if first > final:
            raise BookGap("invalid range")
        if not self.synced:
            if final < self.last:
                return False
            if not first <= self.last <= final:
                raise BookGap("snapshot bridge missing")
        elif int(event["pu"]) != self.last:
            raise BookGap("depth sequence gap")
        bids, asks = level_rows(event["b"]), level_rows(event["a"])
        for book, levels in ((self.bids, bids), (self.asks, asks)):
            for price, qty in levels:
                if qty == 0:
                    book.pop(price, None)
                else:
                    book[price] = qty
        self.last = final
        self.synced = True
        return True

    def sample(self, event_ms, received_ms):
        if not self.synced or not self.bids or not self.asks:
            return None
        bid, ask = max(self.bids), min(self.asks)
        if bid >= ask:
            raise BookGap("crossed book")
        return {"event_ms": event_ms, "received_ms": received_ms,
                "update_id": self.last, "best_bid": str(bid), "best_ask": str(ask),
                "best_bid_qty": str(self.bids[bid]), "best_ask_qty": str(self.asks[ask]),
                "snapshot_limit": 1000, "quality": "sequence_synced"}

class Minutes:
    """UTC event-time buckets of Binance aggregate trades, at configured price bins."""
    def __init__(self, symbol, bin_width, emit, max_bins=5000):
        self.symbol = symbol
        self.width = Decimal(str(bin_width))
        if not self.width.is_finite() or self.width <= 0:
            raise ValueError("invalid bin width")
        self.emit, self.max_bins = emit, max_bins
        self.current = None
        self.last_id = None
        self.discontinuous = True
        self.last_minute = None

    def gap(self):
        self.discontinuous = True
        if self.current:
            self.current["quality"] = "partial"

    def finish(self):
        if self.current:
            record = self.current
            record["levels"] = [
                {"price_bin_low": str(p), "buy_base": str(v[0]), "sell_base": str(v[1])}
                for p, v in sorted(record.pop("_bins").items())
            ]
            self.emit(record)
            self.current = None

    def trade(self, msg, received_ms):
        aid, ts = int(msg["a"]), int(msg["T"])
        p, q = Decimal(str(msg["p"])), Decimal(str(msg["q"]))
        if not p.is_finite() or not q.is_finite() or p <= 0 or q <= 0 or ts <= 0:
            raise ValueError("invalid trade")
        if not isinstance(msg["m"], bool):
            raise ValueError("invalid maker flag")
        if self.last_id is not None:
            if aid <= self.last_id:
                if aid == self.last_id:
                    return
                self.gap()
                return
            if aid != self.last_id + 1:
                self.gap()
        self.last_id = aid
        minute = ts // 60000 * 60000
        if self.last_minute is not None and minute < self.last_minute:
            self.gap()
            return
        if self.current and minute > self.current["minute_ms"]:
            self.finish()
        if self.current is None:
            partial = self.discontinuous or (self.last_minute is not None and minute > self.last_minute + 60000)
            self.current = {"schema": "openbot-aggtrade-minute-v1", "symbol": self.symbol,
                            "minute_ms": minute, "bin_width": str(self.width),
                            "quality": "partial" if partial else "observed_contiguous",
                            "buy_base": Decimal(0), "sell_base": Decimal(0),
                            "quote_volume": Decimal(0), "aggregate_count": 0,
                            "first_agg_id": aid, "_bins": {}}
            self.discontinuous = False
        self.last_minute = minute
        r = self.current
        r["last_agg_id"] = aid
        r["last_event_ms"] = ts
        r["last_received_ms"] = received_ms
        side = "sell_base" if msg["m"] else "buy_base"
        r[side] += q
        r["quote_volume"] += p*q
        r["aggregate_count"] += 1
        price_bin = (p // self.width) * self.width
        bins = r["_bins"]
        if price_bin not in bins and len(bins) >= self.max_bins:
            r["quality"] = "partial"
            r["bins_truncated"] = True
        else:
            v = bins.setdefault(price_bin, [Decimal(0), Decimal(0)])
            v[1 if msg["m"] else 0] += q

def json_default(obj):
    if isinstance(obj, Decimal):
        return str(obj)
    raise TypeError(type(obj).__name__)
