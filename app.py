import json
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer

BASE = "https://fapi.binance.com"
result = {"status": "starting"}

def rest(path):
    try:
        req = urllib.request.Request(BASE + path, headers={"User-Agent": "openbot-connectivity/1"})
        with urllib.request.urlopen(req, timeout=12) as response:
            data = json.load(response)
        return {"ok": True, "shape": type(data).__name__, "count": len(data) if isinstance(data, list) else None}
    except urllib.error.HTTPError as e:
        return {"ok": False, "http": e.code, "reason": "http_error"}
    except Exception as e:
        return {"ok": False, "reason": type(e).__name__}

def stream(url, expected):
    import websocket
    ws = None
    try:
        ws = websocket.create_connection(url, timeout=12)
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            msg = json.loads(ws.recv())
            if msg.get("e") == expected:
                return {"ok": True, "event": expected}
        return {"ok": False, "reason": "event_timeout"}
    except Exception as e:
        return {"ok": False, "reason": type(e).__name__, "http": getattr(e, "status_code", None)}
    finally:
        if ws:
            ws.close()

def run():
    global result
    checks = {}
    for label, path in [
        ("time", "/fapi/v1/time"),
        ("exchange_info", "/fapi/v1/exchangeInfo"),
        ("klines", "/fapi/v1/klines?symbol=BTCUSDT&interval=1m&limit=2"),
        ("agg_trades", "/fapi/v1/aggTrades?symbol=BTCUSDT&limit=5"),
        ("depth", "/fapi/v1/depth?symbol=BTCUSDT&limit=5"),
    ]:
        checks[label] = rest(path)
        if checks[label].get("http") in (403, 418, 429, 451):
            result = {"status": "stopped", "checks": checks}
            return
    for label, url, event in [
        ("trade_stream", "wss://fstream.binance.com/market/ws/btcusdt@aggTrade", "aggTrade"),
        ("depth_stream", "wss://fstream.binance.com/public/ws/btcusdt@depth", "depthUpdate"),
    ]:
        checks[label] = stream(url, event)
        if checks[label].get("http") in (403, 418, 429, 451):
            result = {"status": "stopped", "checks": checks}
            return
    result = {"status": "complete", "checks": checks, "utc_epoch": int(time.time())}
    print(json.dumps(result), flush=True)

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        body = json.dumps(result if self.path == "/report" else {"service": "connectivity-test", "status": result["status"]}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, *args):
        pass

if __name__ == "__main__":
    import os
    threading.Thread(target=run, daemon=True).start()
    HTTPServer(("0.0.0.0", int(os.getenv("PORT", "8080"))), Handler).serve_forever()
