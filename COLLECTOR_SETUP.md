# BTC/ETH public-data collector prototype

This is an opt-in experiment for Binance USD-M public market data. It places no orders, uses no API keys and has not been tested for 24-hour uptime on Northflank. Confirm exchange terms and regional eligibility before running it. Stop on access restrictions and respect rate limits.

## Northflank trial

1. Keep the existing diagnostic on main. Review the `collector-prototype` branch before deploying it.
2. Create a separate service from that branch, with one instance. Use the root Dockerfile and port 8080. Check Northflank's current free-plan limits and charges before adding storage.
3. For a retention test, mount a writable persistent volume at /data with ownership permitting UID 65534 to write. Without a volume, container replacement can erase data. If persistent storage is unavailable, treat this as an ephemeral trial.
4. Set ENABLE_COLLECTOR=1 and DATA_DIR=/data only when ready to collect. Without that flag the image runs the original one-shot diagnostic. Keep a single replica. Do not deploy the branch to the existing diagnostic service unless you intend to replace it.
5. Check /status or /health on the service, and logs. Each symbol should show trade_fresh and book_fresh true. These are recent heartbeat indicators, not proof of full data coverage. Public ingress is optional. Status contains no raw market data or secrets.
6. Check resource metrics and journal files in the service shell. Run a short trial first, then inspect gaps and storage over 24 hours before relying on it. Stop/pause the service to end collection.

## Output and limitations

- /data/openbot-*.jsonl contains UTC event-time minute aggregates of USD-M aggTrade events, buy/sell base quantity, quote volume, and price-bin volumes. BTC bins are 1 USDT and ETH bins 0.1 USDT. These are binned aggregate-trade profiles. VWAP can be computed as summed quote volume / summed base volume over qualified windows. They do not constitute raw exchange-tick footprints or complete historical exchange volume.
- The first minute, shutdown minute, detected gaps, and truncated bins are marked partial. observed_contiguous means no detected aggregate-ID gap in that observed minute. It does not prove completeness against exchange trade totals. Missing minutes are unknown, not zero. No historical backfill or cross-source reconciliation is implemented.
- Sequence-synchronized depth snapshots are sampled approximately once a minute. They include best bid/ask and buy/sell depth walks for 10k and 100k USDT. These are separate one-way notional walks, not round-trip cost estimates or guaranteed fills. Check complete and timestamps. The initial book is limited to 1,000 levels per side, with subsequent updates. No full historical book is stored.
- Reconnects resnapshot depth. Sequence breaks invalidate the local book until resynchronized. HTTP 403/418/429/451 halts collection and attempts to persist ACCESS_HALT.txt. Review the restriction before any restart. A persistent volume is needed to retain the halt marker across replacement.
- A single writer rotates 8 MiB segments and removes oldest matching journal files to stay within approximately 256 MiB. Retention time depends on activity. No off-site backup or authenticated download API is included. Do not run multiple instances against the same directory.
- This prototype does not collect funding, open interest, spot data or full raw trades. It does not integrate with OpenBot C01–C05 yet. It needs load, restart, reconciliation, and retention testing before production use.

## Offline tests

Run `python -m unittest -v` in the repository root. The tests do not contact Binance.
