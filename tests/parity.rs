use jackal_collector::*;
use std::collections::BTreeMap;
const M: u64 = 1_700_000_040_000 / 60000 * 60000;
fn spec(name: &str) -> Spec {
    Spec {
        symbol: name.into(),
        price_scale: 2,
        qty_scale: 3,
        tick_units: 1,
        order_tick_units: None,
        metadata_epoch: 0,
    }
}
fn event<'a>(a: u64, t: u64, p: &'a str, q: &'a str, sell: bool, symbol: &'a str) -> Trade<'a> {
    Trade {
        kind: "aggTrade",
        symbol: symbol.into(),
        id: a,
        ts: t,
        price: p,
        qty: q,
        buyer_maker: sell,
        market: Some(1),
    }
}
#[test]
fn exact_decimal() {
    assert_eq!(units("1.230000", 3).unwrap(), 1230);
    for s in ["1.0001", "-1", "1e4", "nan", "1.", "18446744073709551616"] {
        assert!(units(s, 3).is_err(), "{s}");
    }
}
#[test]
fn discover_and_partition() {
    let str_spec = r#"{"symbols":[{"symbol":"BTCUSDT","status":"TRADING","contractType":"PERPETUAL","quoteAsset":"USDT","marginAsset":"USDT","quantityPrecision":3,"filters":[{"filterType":"PRICE_FILTER","tickSize":"0.0100"},{"filterType":"LOT_SIZE","stepSize":"0.001"}]},{"symbol":"币安USDT","status":"TRADING","contractType":"PERPETUAL","quoteAsset":"USDT","marginAsset":"USDT","quantityPrecision":3,"filters":[{"filterType":"PRICE_FILTER","tickSize":"0.01"},{"filterType":"LOT_SIZE","stepSize":"0.001"}]}]}"#;
    let s = discover(str_spec.as_bytes()).unwrap();
    assert_eq!(s.len(), 2);
    assert_eq!(s[0], Spec { qty_scale: 16, ..spec("BTCUSDT") });
    assert_eq!(s[1], Spec { qty_scale: 16, ..spec("币安USDT") });
    let count = (0..520)
        .filter(|i| shard_for(&format!("S{i}USDT")) == 0)
        .count();
    assert_eq!(count, 264);
}
#[test]
fn reference_python_values() {
    let mut a = Accumulator::new(vec![spec("BTCUSDT")], 100, 100).unwrap();
    a.connected(M - 1);
    a.trade(
        &event(1, M + 10, "100.00", "0.125", false, "BTCUSDT"),
        M + 11,
    )
    .unwrap();
    a.trade(
        &event(2, M + 20, "100.01", "0.250", true, "BTCUSDT"),
        M + 21,
    )
    .unwrap();
    a.trade(
        &event(3, M + 30, "100.00", "0.125", false, "BTCUSDT"),
        M + 31,
    )
    .unwrap();
    a.trade(
        &event(3, M + 30, "100.00", "0.125", false, "BTCUSDT"),
        M + 31,
    )
    .unwrap();
    assert!(a.seal(M + 60000, false).is_empty());
    let group = a.seal(M + 65000, false);
    let r = &group[&M][0];
    assert_eq!((r.buy, r.sell, r.quote, r.count), (250, 250, 5000250, 3));
    assert_eq!(r.levels, vec![(10000, 250, 0, 2), (10001, 0, 250, 1)]);
    assert_eq!(r.quality, "partial");
    assert_eq!(a.bins, 0);
    assert_eq!(a.counts.duplicate_or_out_of_order, 1);
    a.trade(
        &event(4, M + 60001, "100.00", "0.125", false, "BTCUSDT"),
        M + 65001,
    )
    .unwrap();
    let g = a.seal(M + 125000, false);
    assert_eq!(g[&(M + 60000)][0].quality, "observed_contiguous");
}
#[test]
fn gaps_and_late() {
    let mut a = Accumulator::new(vec![spec("BTCUSDT")], 100, 100).unwrap();
    a.connected(M - 1);
    for id in [1, 4, 3] {
        a.trade(&event(id, M + 10, "100", "0.125", false, "BTCUSDT"), M + 11)
            .unwrap();
    }
    assert_eq!(a.counts.missing_id_count, 2);
    assert_eq!(a.counts.out_of_order, 1);
    assert_eq!(a.seal(M + 65000, false)[&M][0].quality, "partial");
    a.trade(
        &event(5, M + 10, "100", "0.125", false, "BTCUSDT"),
        M + 65001,
    )
    .unwrap();
    assert_eq!(a.counts.late_after_seal, 1);
}
#[test]
fn cap_blocks_symbol_minute_not_shard() {
    let mut a = Accumulator::new(vec![spec("BTCUSDT")], 1, 10).unwrap();
    a.connected(M - 1);
    a.trade(&event(1, M + 10, "100", "0.125", false, "BTCUSDT"), M + 11)
        .unwrap();
    // Global cap (1 bin) reached: this trade is dropped, bucket partial, no error.
    a.trade(&event(2, M + 11, "100.01", "0.125", false, "BTCUSDT"), M + 12)
        .unwrap();
    // Further trades in the same blocked minute are also dropped, not fatal.
    a.trade(&event(3, M + 12, "100.02", "0.125", false, "BTCUSDT"), M + 13)
        .unwrap();
    assert_eq!(a.counts.accepted_ids, a.counts.processed);
    let row = &a.seal(M + 65000, false)[&M][0];
    assert_eq!(row.quality, "partial");
    assert_eq!(row.buy, 125);
    assert_eq!(a.counts.capacity_exceeded, 1);
    // Next minute resumes cleanly and seals observed_contiguous.
    a.trade(&event(4, M + 60010, "100", "0.125", false, "BTCUSDT"), M + 65001)
        .unwrap();
    let rows = a.seal(M + 125000, false);
    assert_eq!(rows[&(M + 60000)][0].quality, "observed_contiguous");
    assert_eq!(rows[&(M + 60000)][0].buy, 125);
}
#[test]
fn capacity_isolation_ingest_known_levels_and_other_symbol_exact() {
    // Per-symbol cap 4: BTC blocks at the 5th distinct price in minute M.
    // Trades at already-known levels during the blocked minute need no new
    // bin and must still be counted exactly; the other symbol is untouched;
    // both symbols seal observed_contiguous again in the next minute.
    let mut a = Accumulator::new(vec![spec("BTCUSDT"), spec("ETHUSDT")], 10_000, 4).unwrap();
    a.connected(M - 1);
    // Priming trades in the previous minute establish per-symbol epochs so
    // minute M rows can seal observed_contiguous (first-ever minute is
    // legitimately partial by design).
    a.ingest(&event(1, M - 60000 + 10, "99.00", "0.125", false, "BTCUSDT"), M - 59990)
        .unwrap();
    a.ingest(&event(1, M - 60000 + 10, "199.00", "1", false, "ETHUSDT"), M - 59990)
        .unwrap();
    for (id, p) in [(2u64, "100.00"), (3, "100.01"), (4, "100.02"), (5, "100.03")] {
        a.ingest(&event(id, M + 10 + id, p, "0.125", false, "BTCUSDT"), M + 20 + id)
            .unwrap();
    }
    // 5th distinct price: capacity trigger, dropped, not fatal, not quarantined.
    a.ingest(&event(6, M + 15, "100.04", "0.125", false, "BTCUSDT"), M + 25)
        .unwrap();
    // Trade at an already-known level: accepted exactly (no new bin).
    a.ingest(&event(7, M + 16, "100.01", "0.125", false, "BTCUSDT"), M + 26)
        .unwrap();
    // New level again: still dropped while blocked.
    a.ingest(&event(8, M + 17, "100.05", "0.125", false, "BTCUSDT"), M + 27)
        .unwrap();
    // Other symbol in the same minute: completely unaffected.
    for (id, p) in [(2u64, "200.00"), (3, "200.01"), (4, "200.00")] {
        a.ingest(&event(id, M + 10 + id, p, "1", false, "ETHUSDT"), M + 20 + id)
            .unwrap();
    }
    let rows = a.seal(M + 65000, false);
    let btc = &rows[&M][0];
    let eth = &rows[&M][1];
    assert_eq!(btc.symbol, "BTCUSDT");
    assert_eq!(btc.quality, "partial");
    assert_eq!(btc.levels.len(), 4);
    assert_eq!(btc.count, 5); // ids 2-5 plus the known-level id 7; 6 and 8 dropped
    assert_eq!(btc.buy, 625);
    assert_eq!(btc.high, 10003); // dropped 100.04/100.05 extremes are absent, flagged partial
    assert_eq!(btc.low, 10000);
    // Included-subset conservation: level sums equal row totals exactly.
    assert_eq!(btc.levels.iter().map(|l| l.1).sum::<u128>(), btc.buy);
    assert_eq!(btc.levels.iter().map(|l| l.2).sum::<u128>(), btc.sell);
    assert_eq!(btc.levels.iter().map(|l| l.3).sum::<u64>(), btc.count);
    assert_eq!(eth.symbol, "ETHUSDT");
    assert_eq!(eth.quality, "observed_contiguous");
    assert_eq!(eth.count, 3);
    assert_eq!(eth.buy, 3000);
    assert_eq!(eth.levels.len(), 2);
    assert_eq!(a.counts.capacity_exceeded, 1);
    assert_eq!(a.counts.rejected_trades, 0);
    assert_eq!(a.counts.quarantined_frames, 0);
    assert_eq!(a.counts.accepted_ids, a.counts.processed);
    assert!(a.symbols.iter().all(|s| s.quarantine.is_none()));
    // Next minute: both symbols recover to exact observed_contiguous rows.
    a.ingest(&event(9, M + 60010, "100.00", "0.125", false, "BTCUSDT"), M + 65001)
        .unwrap();
    a.ingest(&event(5, M + 60010, "200.01", "1", false, "ETHUSDT"), M + 65001)
        .unwrap();
    let rows = a.seal(M + 125000, false);
    assert_eq!(rows[&(M + 60000)][0].quality, "observed_contiguous");
    assert_eq!(rows[&(M + 60000)][0].count, 1);
    assert_eq!(rows[&(M + 60000)][0].buy, 125);
    assert_eq!(rows[&(M + 60000)][1].quality, "observed_contiguous");
    assert_eq!(rows[&(M + 60000)][1].buy, 1000);
}
#[test]
fn capacity_isolation_at_production_cap_5000() {
    // Production bounds: global 100_000 bins, per-symbol 5_000 levels.
    // 5,100 distinct BTC prices in one minute must block only BTC's new
    // levels (partial row, 5,000 levels retained), never halt the shard,
    // and leave ETH's same-minute row exact.
    let mut a = Accumulator::new(vec![spec("BTCUSDT"), spec("ETHUSDT")], 100_000, 5_000).unwrap();
    a.connected(M - 1);
    // Priming trades (previous minute) so minute M can seal contiguous.
    a.ingest(&event(1, M - 60000 + 10, "99.00", "0.001", false, "BTCUSDT"), M - 59990)
        .unwrap();
    a.ingest(&event(1, M - 60000 + 10, "199.00", "1", false, "ETHUSDT"), M - 59990)
        .unwrap();
    let mut eth_id = 1u64;
    for i in 0..5100u64 {
        let p = format!("{}.{:02}", 100 + i / 100, i % 100);
        a.ingest(
            &event(i + 2, M + 1000 + i, &p, "0.001", false, "BTCUSDT"),
            M + 2000 + i,
        )
        .unwrap();
        if i % 100 == 0 {
            eth_id += 1;
            a.ingest(
                &event(eth_id, M + 1000 + i, "200.00", "1", false, "ETHUSDT"),
                M + 2000 + i,
            )
            .unwrap();
        }
    }
    // Known-level BTC trade after the blocked stretch: accepted exactly.
    a.ingest(&event(5102, M + 9000, "100.00", "0.001", false, "BTCUSDT"), M + 9100)
        .unwrap();
    let rows = a.seal(M + 65000, false);
    let btc = &rows[&M][0];
    let eth = &rows[&M][1];
    assert_eq!(btc.quality, "partial");
    assert_eq!(btc.levels.len(), 5000);
    assert_eq!(btc.count, 5001);
    assert_eq!(btc.levels.iter().map(|l| l.3).sum::<u64>(), btc.count);
    assert_eq!(eth.quality, "observed_contiguous");
    assert_eq!(eth.count, eth_id - 1); // priming trade was in the previous minute
    assert_eq!(a.counts.capacity_exceeded, 1);
    assert_eq!(a.counts.accepted_ids, a.counts.processed + a.counts.late_after_seal);
    assert!(a.symbols.iter().all(|s| s.quarantine.is_none()));
}
#[test]
fn disconnect_marks_partial() {
    let mut a = Accumulator::new(vec![spec("BTCUSDT")], 100, 100).unwrap();
    a.connected(M - 1);
    a.trade(&event(1, M + 10, "100", "0.125", false, "BTCUSDT"), M + 11)
        .unwrap();
    a.seal(M + 65000, false);
    a.trade(
        &event(2, M + 60010, "100", "0.125", false, "BTCUSDT"),
        M + 65001,
    )
    .unwrap();
    a.disconnected();
    a.connected(M + 65002);
    assert_eq!(
        a.seal(M + 125000, false)[&(M + 60000)][0].quality,
        "partial"
    );
}
#[test]
fn wrong_market_off_tick() {
    let mut s = spec("BTCUSDT");
    s.tick_units = 5;
    let mut a = Accumulator::new(vec![s], 100, 100).unwrap();
    a.connected(M - 1);
    let mut t = event(1, M + 1, "100.00", "0.125", false, "BTCUSDT");
    t.market = Some(2);
    assert!(a.trade(&t, M + 2).is_err());
    t.market = Some(1);
    t.price = "100.01";
    assert!(a.trade(&t, M + 2).is_err());
    assert_eq!(a.counts.processed, 0);
}
#[test]
fn profile_ties_and_voids() {
    let m = BTreeMap::from([
        (
            90,
            Level {
                buy: 20,
                sell: 0,
                count: 1,
            },
        ),
        (
            100,
            Level {
                buy: 40,
                sell: 0,
                count: 1,
            },
        ),
        (
            120,
            Level {
                buy: 20,
                sell: 0,
                count: 1,
            },
        ),
    ]);
    assert_eq!(
        profile(&m, 70).unwrap(),
        Profile {
            poc: 100,
            val: 90,
            vah: 100,
            captured: 60,
            total: 80
        }
    );
}
#[test]
fn profile_fraction_and_validation() {
    let mut a = Accumulator::new(vec![spec("BTCUSDT")], 100, 100).unwrap();
    a.connected(M - 1);
    a.trade(&event(1, M + 1, "100", "0.125", false, "BTCUSDT"), M + 2)
        .unwrap();
    a.trade(&event(2, M + 2, "102", "0.125", true, "BTCUSDT"), M + 3)
        .unwrap();
    let mut g = a.seal(M + 65000, false).remove(&M).unwrap();
    let v = summarize(&g, M, M + 60000).unwrap();
    assert_eq!(v["observed_cvd_units"], serde_json::json!(0));
    assert_eq!(
        v["vwap_price_units_fraction"]["numerator"],
        serde_json::json!(2525000)
    );
    assert_eq!(
        v["vwap_price_units_fraction"]["denominator"],
        serde_json::json!(250)
    );
    assert_eq!(v["quality"], "partial");
    g[0].buy += 1;
    assert!(summarize(&g, M, M + 60000).is_err());
}
#[test]
fn full_universe_synthetic_replay() {
    let specs: Vec<_> = (0..520).map(|i| spec(&format!("S{i}USDT"))).collect();
    let start = std::time::Instant::now();
    for shard in 0..2 {
        let local: Vec<_> = specs
            .iter()
            .filter(|s| shard_for(&s.symbol) == shard)
            .cloned()
            .collect();
        let mut a = Accumulator::new(local.clone(), 100000, 5000).unwrap();
        a.connected(M - 1);
        for k in 1..=400 {
            let p = format!("{}.01", 100 + k % 50);
            for s in &local {
                a.trade(
                    &event(k, M + k * 100, &p, "0.125", k % 2 == 1, &s.symbol),
                    M + k * 100 + 2,
                )
                .unwrap();
            }
        }
        let g = a.seal(M + 65000, false);
        let rows = &g[&M];
        assert_eq!(rows.len(), local.len());
        assert_eq!(
            rows.iter().map(|r| r.count).sum::<u64>(),
            local.len() as u64 * 400
        );
        assert_eq!(a.peak_bins, 50 * local.len());
        assert!(rows
            .iter()
            .all(|r| r.buy == 25000 && r.sell == 25000 && r.levels.len() == 50));
        println!(
            "shard {shard}: symbols={} events={} peak_bins={}",
            local.len(),
            a.counts.processed,
            a.peak_bins
        );
    }
    println!(
        "520-symbol/208000-event core replay elapsed {:?}",
        start.elapsed()
    );
}

#[test]
fn escaped_unicode_symbol() {
    let t:Trade=serde_json::from_str(r#"{"e":"aggTrade","s":"\u5e01\u5b89USDT","a":1,"T":1700000000000,"p":"1.00","q":"0.125","m":false}"#).unwrap();
    assert_eq!(t.symbol, "币安USDT");
}
#[test]
fn replay_python_generated_evidence() {
    let f: serde_json::Value =
        serde_json::from_str(include_str!("../fixtures/python_parity.json")).unwrap();
    let mut a = Accumulator::new(vec![spec("BTCUSDT"), spec("ETHUSDT")], 100000, 5000).unwrap();
    let mut got: Vec<Row> = Vec::new();
    for op in f["operations"].as_array().unwrap() {
        if let Some(t) = op.get("connect") {
            a.connected(t.as_u64().unwrap());
        } else if op.get("disconnect").is_some() {
            a.disconnected();
        } else if let Some(t) = op.get("trade") {
            let text = t.to_string();
            let t: Trade = serde_json::from_str(&text).unwrap();
            a.trade(&t, op["recv_ms"].as_u64().unwrap()).unwrap();
        } else {
            for (_, mut rows) in a.seal(
                op["seal"].as_u64().unwrap(),
                op["finish"].as_bool().unwrap(),
            ) {
                got.append(&mut rows);
            }
        }
    }
    let mut expected: Vec<Row> = serde_json::from_value(f["expected"].clone()).unwrap();
    expected.sort_by_key(|r| (r.minute_ms, r.symbol.clone()));
    got.sort_by_key(|r| (r.minute_ms, r.symbol.clone()));
    assert_eq!(got, expected);
    let counts = serde_json::to_value(&a.counts).unwrap();
    for (k, v) in f["metrics"].as_object().unwrap() {
        assert_eq!(counts[k], *v, "{k}");
    }
}

#[test]
fn wide_executed_quantity_and_fault_isolation() {
    let mut a = Accumulator::new(vec![
        Spec { qty_scale: 16, ..spec("BTCUSDT") },
        Spec { qty_scale: 16, ..spec("ETHUSDT") },
    ], 100, 100).unwrap();
    a.connected(M-1);
    assert_eq!(wide_units("1000000000000.1234567890123456",16).unwrap(),10000000000001234567890123456);
    a.ingest(&event(1,M+1,"100.00","0.0000000000000001",false,"BTCUSDT"),M+2).unwrap();
    a.ingest(&event(1,M+1,"100.00","0.1234567890123456",false,"ETHUSDT"),M+2).unwrap();
    a.ingest(&event(2,M+3,"100.001","0.001",false,"BTCUSDT"),M+4).unwrap();
    a.ingest(&event(3,M+5,"100.00","1",false,"BTCUSDT"),M+6).unwrap();
    a.ingest(&event(2,M+5,"100.01","1.0000000000000000",true,"ETHUSDT"),M+6).unwrap();
    assert_eq!(a.counts.rejected_trades,1);
    assert_eq!(a.counts.quarantined_frames,1);
    assert!(a.symbols[0].quarantine.as_ref().unwrap().contains("price: precision loss"));
    assert!(a.symbols[1].quarantine.is_none());
    let g=a.seal(M+65000,false);
    assert_eq!(g[&M][0].count,1);
    assert_eq!(g[&M][0].quality,"partial");
    assert_eq!(g[&M][1].count,2);
    a.ingest(&event(4,M+60005,"100.00","1",false,"BTCUSDT"),M+65006).unwrap();
    a.ingest(&event(3,M+60005,"100.00","1",false,"ETHUSDT"),M+65006).unwrap();
    let g=a.seal(M+125000,false);
    assert_eq!(g[&(M+60000)].len(),1);
    assert_eq!(g[&(M+60000)][0].symbol,"ETHUSDT");
    assert_eq!(g[&(M+60000)][0].quality,"observed_contiguous");
}

#[test]
fn quantity_precision_overflow_and_global_capacity_isolated() {
    let mut a=Accumulator::new(vec![Spec {qty_scale:16,..spec("BTCUSDT")},spec("ETHUSDT")],1,100).unwrap();
    a.connected(M-1);
    a.ingest(&event(1,M+1,"100","0.00000000000000001",false,"BTCUSDT"),M+2).unwrap();
    assert!(a.symbols[0].quarantine.as_ref().unwrap().contains("quantity: precision loss"));
    a.ingest(&event(1,M+1,"100","1",false,"ETHUSDT"),M+2).unwrap();
    // Global cap reached for ETH that minute: dropped + counted, not fatal, not quarantined.
    a.ingest(&event(2,M+2,"101","1",false,"ETHUSDT"),M+3).unwrap();
    assert_eq!(a.counts.capacity_exceeded,1);
    assert!(a.symbols[1].quarantine.is_none());
    assert_eq!(a.counts.accepted_ids, a.counts.processed + a.counts.late_after_seal);
}

#[test]
fn diagnostic_is_bounded_and_quarantine_does_not_hide_wrong_market() {
    let mut a=Accumulator::new(vec![spec("BTCUSDT")],100,100).unwrap();
    a.connected(M-1);
    let long="9".repeat(10000);
    a.ingest(&event(1,M+1,"100",&long,false,"BTCUSDT"),M+2).unwrap();
    assert!(a.symbols[0].quarantine.as_ref().unwrap().len()<512);
    let mut t=event(2,M+2,"100","1",false,"BTCUSDT");
    t.market=Some(2);
    assert!(a.ingest(&t,M+3).is_err());
}
