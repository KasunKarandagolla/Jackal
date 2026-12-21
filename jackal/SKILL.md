# Jackal collector data retrieval — supporting evidence only

Use the companion collector_client.py in the approved Jackal-owned research
root. It is a deterministic data tool, not a trading or execution worker.
Read FINAL_ARCHITECTURE.md for the contract. Do not install another copy
of Jackal or adopt another agent's state. Owner supplies two HTTPS origins
and dedicated data tokens in OpenBot vault, passed as process environment
without logging or exposing values. Never print environment variables.

1. Run sync before a research cycle or on the host's bounded deterministic
   scheduler. Inspect result limits, missing segments, and separate boot IDs.
   If incomplete, fetch only remaining pages/batches or mark unavailable.
   No continuous LLM invocation. Use current cutoff and UTC window boundaries.
2. C01/C02: use benchmark minute data where justified, plus whole-market
   5m flow summaries. C03: use market output via local table inspection
   rather than dumping the entire JSON into the LLM.
3. C03/C04: request cards (max 16) for 15m profiles or daily summaries.
   Query footprint ladder only for a decisive window, render locally.
   Keep profile unavailable/partial vs contiguous-observed distinct.
4. C05: request focus only where the analytical hypothesis needs minute
   evidence. Split by manifest shard, <=8 per shard, TTL <=2h. A focus
   call replaces that shard's existing list; aggregate all active needs
   before replacing. Starts prospectively at next minute. Never assume
   historical 1m detail existed before focus.
5. Do not merge overlapping lanes, different boots or incompatible scales.
   Do not substitute zero for unavailable. Validate freshness and current
   manifest. CVD is window-relative, not infinite/cross-venue. Do not call
   confirmed absorption/exhaustion from an executed footprint alone.
6. Collector output is not G1 reconciled. Native Binance verification and
   an approved evidence binding are mandatory before decision-boundary use.
   Keep production_routable false. Use native live execution quotes and depth,
   fund/OI and existing optional Basis as appropriate. No trading APIs here.

Owner install: copy the two source files collector_client.py and SKILL.md into
Jackal's own isolated tools/skill location, set private environment via vault,
choose an explicit local SQLite cache path in that root, and test sync/market/
cards against the qualified endpoints. No paid dependency or LLM call needed.
This package has not modified the installed Windows agent; owner-authorized
binding and remote endpoint acceptance remain mandatory.
