# Jackal full-universe capacity qualification (not production)

This isolated branch performs actual aggregate-trade price-level aggregation, not
a connectivity-only smoke test. It does not provide a qualified production data
feed. No orders, API keys, Basis, depth-stream collection, or live research
integration. No automatic service creation, provisioning, or plan changes.
The provider's free tier is not recommended for production and its local
storage disappears on restart. A capacity pass cannot resolve those limitations.

## Deployment (owner-controlled, only after billing review)

Existing free services, one replica each, 0.1 shared vCPU / 256 MB / 1 GB
ephemeral storage. Disable CI/CD before changing source if needed to prevent
surprise redeployments. Select branch `collector-qualification-v1`, repository
Dockerfile. Do not change compute, storage, networking plan or add services.
Prefer private port 8080; use the existing Northflank Shell and logs to read
status. If an existing public port remains, health is public; status requires
a token. Use HTTPS only for public access. No need for a new public port.

Use the same UTC start/end in each service, at most 24 hours apart. Set start
a few minutes in the future after both services have been configured. Example
values below are deliberately placeholders, not working dates. Never paste a
status token into a public log or GitHub.

| Variable | Service 1 | Service 2 |
| --- | --- | --- |
| ENABLE_LOAD_TEST | 1 | 1 |
| SHARD | 0 | 1 |
| SYMBOL_LIMIT | 0 | 0 |
| TEST_START_UTC | same YYYY-MM-DDTHH:MM:SSZ | same |
| TEST_END_UTC | same UTC timestamp, up to 24h later | same |
| STATUS_TOKEN | private random string | private random string |
| DATA_DIR | /data | /data |
| PORT | 8080 | 8080 |

0 means no subset limit. A stable hash selects a disjoint assignment; shard
counts need not be exactly 260 each or balanced by activity. Compare both
universe SHA-256 values and verify counts/unions. Universe membership is pinned
for a run, not continuously relisted. Use a small SYMBOL_LIMIT only for
deployment confirmation if needed, never as full-universe evidence.

If the enable flag is absent the container serves health only without public
exchange calls. The test stops collector traffic at the absolute deadline
(with bounded socket/shutdown timeout) or hard failure. Container stays alive
so logs/status can be inspected and the platform is not prompted to restart
because the diagnostic ended. Owner should pause it after retrieving evidence.
A platform restart before the deadline starts a new boot/partial session;
no session should be assumed continuous across boots. Stop manually on access
restriction; no IP rotation, proxies, or retry within that boot.

## Status from Northflank Shell

```sh
python - <<'PY'
import os, urllib.request
r=urllib.request.Request("http://127.0.0.1:8080/status",
    headers={"Authorization":"Bearer "+os.environ["STATUS_TOKEN"]})
print(urllib.request.urlopen(r, timeout=5).read().decode())
PY
```

`ls -lh /data/qualification` lists bounded compressed minute segments.
The logs also contain a summary every ten seconds. No raw event payloads or
secrets in the status. No public download endpoint. Download evidence via
approved means only, while taking egress limits into account.

## What it measures

Exact tick-aligned integer price and base quantity, separate aggressor buy/sell
volumes and aggregate-event counts, OHLC, exact quote numerator, event clock,
sequence IDs and quality. Unit scale: divide price and quantity by their
respective 10^scale; quote numerator by 10^(price_scale+qty_scale).
Minute footprint rows are compressed (gzip level 1), rotated by closed minute,
with bounded storage, temporary headroom and age-based deletion. No per-event
disk writes. The process samples CPU, cgroup memory and throttling, peak price
bins, segment bytes, write time, event-time lag histogram and per-symbol last
trade/gap counters. It records the newest small volume-summary sample for
independent closed-candle comparisons. Aggregate event counts are not counts
of all individual executions.

`observed_contiguous` means no detected aggregate ID break in that observation
window, NOT complete reconciliation. Quiet symbols do not imply zero trades
merely because no event arrived. Startup/reconnect and shutdown windows are
partial; late events after sealing, out-of-order IDs, nonzero gaps, unknown
clock skew, storage loss or capacity stops prohibit a clean quality claim.
Trade timestamps are exchange event time; local receive time is a lag estimate,
including clock offset and network/processing delay. A 5-second sealing delay
is a test parameter. Any late-after-seal invalidates the affected evidence;
the diagnostic intentionally does not edit already-written immutable segments.

The initial limits (100,000 concurrent price bins, 5,000/symbol-minute,
210 MiB cgroup memory, 600 MiB journal cap and 150 MiB free disk floor) are
safety limits, not claims of sustained capacity. If one is exceeded, stop and
record the failure; do not coarsen the bins or discard events silently.
This implementation requires the platform's Linux cgroup memory counter
for a valid resource gate; if the counter is unavailable, use dashboard
metrics and treat the software metric as unknown.

## Gate

- Full identical universe digest; disjoint shard manifests; compare assigned,
  observed and quiet/unobserved symbols with exchange data.
- Sustained CPU safely below allocated 0.1 vCPU, memory safely below 256 MB;
  use cgroup dashboard metrics, check throttling, RSS and peak samples.
- No unexplained gaps, late arrivals, capacity stops, silent event dropping
  or persistent processing backlog. Reconnect/gap counters must be reviewed.
- Measure storage bytes/minute and retained duration during high-activity
  periods. Count evictions and inspect compressed files.
- Compare same-window close/volume/taker-buy quantities to Binance candles,
  accounting for aggregate-feed semantic differences; no reconciled claim yet.
- Compare account billing, bandwidth and build usage with the actual free
  allowance before and after. Do not enable paid features or assume a hard
  $0 cap exists.
- This run has no automated REST backfill or persistent archive; continuity
  across restart and seven-day reliability remain separate mandatory gates.
  Do not promote based on capacity results alone.

Offline tests: `python -m unittest -v test_loadtest.py`. No network required.
