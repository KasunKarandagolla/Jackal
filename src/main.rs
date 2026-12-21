mod journal;
mod tier;
mod api;
use anyhow::{bail, ensure, Context, Result};
use chrono::DateTime;
use futures_util::{SinkExt, StreamExt};
use jackal_collector::{discover, manifest_hash, shard_for, Accumulator, Trade};
use journal::MIB;
use tier::{TierStore,Focus};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    env, fs,
    
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tiny_http::{Header, Response, Server, StatusCode};
use tokio::time::{interval, sleep, timeout, MissedTickBehavior};
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{protocol::WebSocketConfig, Error as WsError, Message},
};

const WS: &str = "wss://fstream.binance.com/market/stream";
const REST: &str = "https://fapi.binance.com/fapi/v1/exchangeInfo";
const STOP_CODES: [u16; 4] = [403, 418, 429, 451];
type State = Arc<Mutex<Value>>;
type Stop = Arc<AtomicBool>;

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
fn parse_utc(v: &str) -> Result<u64> {
    let t = DateTime::parse_from_rfc3339(v)?;
    ensure!(
        t.offset().local_minus_utc() == 0 && t.timestamp_millis() > 0,
        "UTC time required"
    );
    Ok(t.timestamp_millis() as u64)
}
fn merge(state: &State, delta: Value) {
    let mut s = state.lock().unwrap();
    if let (Some(dst), Some(src)) = (s.as_object_mut(), delta.as_object()) {
        dst.extend(src.clone());
    }
}
fn print_summary(state: &State) {
    let mut v = state.lock().unwrap().clone();
    if let Some(o) = v.as_object_mut() {
        o.remove("symbols");
        o.remove("sample");
    }
    println!("{v}");
}
fn is_stop(code: u16) -> bool {
    STOP_CODES.contains(&code)
}
fn ws_denied(e: &WsError) -> bool {
    matches!(e,WsError::Http(resp) if is_stop(resp.status().as_u16()))
}
fn memory() -> Option<u64> {
    [
        "/sys/fs/cgroup/memory.current",
        "/sys/fs/cgroup/memory/memory.usage_in_bytes",
    ]
    .iter()
    .find_map(|p| fs::read_to_string(p).ok()?.trim().parse().ok())
}
fn cpu_usage() -> Option<u64> {
    let s = fs::read_to_string("/sys/fs/cgroup/cpu.stat").ok()?;
    s.lines().find_map(|line| {
        let (k, v) = line.split_once(' ')?;
        if k == "usage_usec" {
            v.parse().ok()
        } else {
            None
        }
    })
}
fn cpu_stat() -> Value {
    let mut m = serde_json::Map::new();
    if let Ok(s) = fs::read_to_string("/sys/fs/cgroup/cpu.stat") {
        for line in s.lines() {
            if let Some((k, v)) = line.split_once(' ') {
                if let Ok(n) = v.parse::<u64>() {
                    m.insert(k.into(), json!(n));
                }
            }
        }
    }
    Value::Object(m)
}
fn safe_equal(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b) {
        diff |= *x ^ *y;
    }
    diff == 0
}
fn start_http(state: State, stop: Stop, token: String, port: u16, mut gateway:api::Gateway) -> Result<()> {
    let server = Server::http(("0.0.0.0", port)).map_err(|e| anyhow::anyhow!("HTTP bind: {e}"))?;
    std::thread::spawn(move || {
        let expected = format!("Bearer {token}");
        let mut last_status: Option<Instant> = None;
        while !stop.load(Ordering::Relaxed) {
            let req = match server.recv_timeout(Duration::from_millis(500)) {
                Ok(Some(r)) => r,
                Ok(None) => continue,
                Err(_) => break,
            };
            if req.url().starts_with("/v1/") {gateway.handle(req,&state);continue;}
            let (status, body) = if req.method() != &tiny_http::Method::Get {
                (405, "{}".into())
            } else if req.url() == "/health" {
                (
                    200,
                    "{\"process\":\"alive\",\"production_routable\":false}".into(),
                )
            } else if req.url() == "/status" {
                let allowed = !token.is_empty()
                    && req.headers().iter().any(|h| {
                        h.field.equiv("Authorization")
                            && safe_equal(h.value.as_str().as_bytes(), expected.as_bytes())
                    });
                if !allowed {
                    (403, "{}".into())
                } else if last_status.is_some_and(|i| i.elapsed() < Duration::from_secs(1)) {
                    (429, "{}".into())
                } else {
                    last_status = Some(Instant::now());
                    (200, state.lock().unwrap().to_string())
                }
            } else {
                (404, "{}".into())
            };
            let mut response = Response::from_string(body).with_status_code(StatusCode(status));
            response.add_header(
                Header::from_bytes(&b"Content-Type"[..], &b"application/json"[..]).unwrap(),
            );
            response
                .add_header(Header::from_bytes(&b"Cache-Control"[..], &b"no-store"[..]).unwrap());
            let _ = req.respond(response);
        }
    });
    Ok(())
}
struct Settings {
    start: u64,
    end: u64,
    shard: usize,
    limit: usize,
    continuous:bool,
}
impl Settings {
    fn from_env() -> Result<Self> {
        let start = parse_utc(&env::var("TEST_START_UTC")?)?;
        let end = parse_utc(&env::var("TEST_END_UTC")?)?;
        let continuous=env::var("ENABLE_CONTINUOUS").as_deref()==Ok("1");
        ensure!(end>start && end-start<=if continuous{30*86_400_000}else{86_400_000},
            "owner lease must be <=24h qualification or <=30d continuous");
        ensure!(!continuous||env::var("ENABLE_LOAD_TEST").as_deref()!=Ok("1"),"test and continuous modes mutually exclusive");
        let shard: usize = env::var("SHARD")?.parse()?;
        ensure!(shard <= 1, "shard must be 0 or 1");
        let limit = env::var("SYMBOL_LIMIT")
            .unwrap_or_else(|_| "0".into())
            .parse()?;
        ensure!(
            !env::var("STATUS_TOKEN").unwrap_or_default().is_empty(),
            "STATUS_TOKEN required"
        );
        Ok(Self {
            start,
            end,
            shard,
            limit,
            continuous,
        })
    }
}
#[derive(Deserialize)]
struct Envelope<'a> {
    #[serde(borrow)]
    data: Option<Trade<'a>>,
}
struct Sampler {
    last: Instant,
    usage: Option<u64>,
    peak_cpu: f64,
    peak_memory: u64,
}
impl Sampler {
    fn new() -> Self {
        Self {
            last: Instant::now(),
            usage: cpu_usage(),
            peak_cpu: 0.0,
            peak_memory: 0,
        }
    }
    fn report(&mut self, acc: &Accumulator, journal: &TierStore, state: &State, phase: &str) {
        let elapsed = self.last.elapsed().as_secs_f64();
        let current = cpu_usage();
        let cpu = match (self.usage, current) {
            (Some(old), Some(new)) if new >= old && elapsed > 0.0 => {
                Some((new - old) as f64 / (elapsed * 1000.0))
            }
            _ => None,
        };
        self.usage = current;
        self.last = Instant::now();
        let mem = memory();
        if let Some(c) = cpu {
            self.peak_cpu = self.peak_cpu.max(c);
        }
        if let Some(m) = mem {
            self.peak_memory = self.peak_memory.max(m);
        }
        let symbols: serde_json::Map<String, Value> = acc
            .specs
            .iter()
            .zip(&acc.symbols)
            .map(|(s, x)| (s.symbol.clone(), json!(x)))
            .collect();
        merge(
            state,
            json!({"phase":phase,"reported_ms":now(),"observed_symbols":acc.observed(),
            "quarantined_count":acc.symbols.iter().filter(|s|s.quarantine.is_some()).count(),
            "quarantine_sample":acc.symbols.iter().filter_map(|s|s.quarantine.as_ref()).take(8).collect::<Vec<_>>(),
            "events":acc.counts,"active_bins":acc.bins,"peak_bins":acc.peak_bins,"latency_p95_upper_ms":acc.p95(),
            "lag_hist":acc.lag_hist,"peak_latency_ms":acc.peak_lag,
            "cpu_pct_of_0_1_vcpu":cpu,"peak_sample_cpu_pct":self.peak_cpu,"cgroup_cpu":cpu_stat(),
            "memory_cgroup_bytes":mem,"peak_sample_memory_bytes":self.peak_memory,
            "qualification_degraded":acc.counts.rejected_trades>0 || acc.counts.gap_events>0 || acc.counts.late_after_seal>0 || acc.counts.out_of_order>0 || acc.counts.reconnects>0 || acc.counts.capacity_exceeded>0 || journal.degraded(),
            "journal":journal.status(),"symbols":symbols}),
        );
        print_summary(state);
    }
}
async fn fetch_universe(client:&reqwest::Client)->Result<Vec<jackal_collector::Spec>> {
    let mut response = client.get(REST).send().await?;
    ensure!(
        !is_stop(response.status().as_u16()),
        "access_or_rate_limit_{}",
        response.status().as_u16()
    );
    ensure!(
        response.status().is_success(),
        "exchange info HTTP {}",
        response.status()
    );
    ensure!(
        response.content_length().is_none_or(|n| n < 16 * MIB),
        "exchange info exceeds cap"
    );
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        ensure!(
            bytes.len().saturating_add(chunk.len()) < 16 * MIB as usize,
            "exchange info exceeds cap"
        );
        bytes.extend_from_slice(&chunk);
    }
    discover(&bytes)
}
async fn run(settings: Settings, state: State, stop: Stop, boot: String, focus:Focus) -> Result<()> {
    merge(
        &state,
        json!({"phase":"waiting","start_ms":settings.start,"end_ms":settings.end,"shard":settings.shard,"mode":if settings.continuous{"continuous_lease"}else{"qualification"}}),
    );
    while now() < settings.start && !stop.load(Ordering::Relaxed) {
        sleep(Duration::from_millis(500)).await;
    }
    if now() >= settings.end || stop.load(Ordering::Relaxed) {
        merge(&state, json!({"phase":"expired"}));
        return Ok(());
    }
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .redirect(reqwest::redirect::Policy::none())
        .user_agent("jackal-capacity-rust/0.1")
        .build()?;
    let universe = fetch_universe(&client).await?;
    let hash = manifest_hash(&universe)?;
    let mut specs: Vec<_> = universe
        .iter()
        .filter(|x| shard_for(&x.symbol) == settings.shard)
        .cloned()
        .collect();
    if settings.limit > 0 {
        specs.truncate(settings.limit);
    }
    ensure!(
        !specs.is_empty() && specs.len() <= 1024,
        "invalid shard size"
    );
    let streams: Vec<_> = specs
        .iter()
        .map(|s| format!("{}@aggTrade", s.symbol.to_lowercase()))
        .collect();
    merge(
        &state,
        json!({"phase":"connecting","universe_count":universe.len(),"universe_sha256":hash,
        "shard_sha256":manifest_hash(&specs)?,"assigned_count":specs.len(),"coverage_limit":settings.limit,"data_quality":"not_reconciled",
        "assigned_symbols":specs.iter().map(|s|&s.symbol).collect::<Vec<_>>()}),
    );
    let mut acc = Accumulator::new(specs, 100000, 5000)?;
    let root=api::root();
    if let Some(parent)=root.parent(){
        let old=parent.join("qualification-rust");
        if old.exists(){ensure!(!fs::read_dir(old)?.any(|e|e.is_ok_and(|v|v.file_name().to_string_lossy().ends_with(".gz"))),"legacy V2 journal present: export before migration");}
    }
    let mut journal=TierStore::new(root,boot,focus)?;
    journal.trim(now())?;
    let mut sample = Sampler::new();
    let mut delay = 1u64;
    let mut throttle_ticker = interval(Duration::from_secs(1));
    throttle_ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut last_report = Instant::now() - Duration::from_secs(10);
    let mut last_trim = Instant::now();
    let mut next_manifest_check=now()+86_400_000;
    let outcome:Result<()>=async{
        'outer: while now()<settings.end&&!stop.load(Ordering::Relaxed) {
            if settings.continuous&&now()>=next_manifest_check {
                let revised=fetch_universe(&client).await?;
                ensure!(manifest_hash(&revised)?==hash,"universe_changed_restart_required");
                next_manifest_check=now()+86_400_000;
            }
            let config=WebSocketConfig::default().max_message_size(Some(MIB as usize)).max_frame_size(Some(MIB as usize));
            let connected=timeout(Duration::from_secs(10),connect_async_with_config(WS,Some(config),false)).await;
            let mut ws=match connected{
                Ok(Ok((ws,_)))=>ws,
                Ok(Err(e)) if ws_denied(&e)=>bail!("access_or_rate_limit_websocket"),
                _=>{acc.counts.reconnects+=1;acc.disconnected();merge(&state,json!({"phase":"reconnecting"}));
                    sleep(Duration::from_secs(delay)).await;delay=(delay*2).min(60);continue 'outer;}
            };
            let subscribe=json!({"method":"SUBSCRIBE","params":streams,"id":1});
            let send=timeout(Duration::from_secs(10),ws.send(Message::Text(subscribe.to_string().into()))).await;
            if !matches!(send,Ok(Ok(()))){
                acc.counts.reconnects+=1;acc.disconnected();sleep(Duration::from_secs(delay)).await;delay=(delay*2).min(60);continue 'outer;
            }
            let connected_at=Instant::now();let mut last_frame=Instant::now();let mut ack=false;
            loop {
                if now()>=settings.end||stop.load(Ordering::Relaxed){let _=timeout(Duration::from_secs(1),ws.close(None)).await;break 'outer;}
                tokio::select!{
                    biased;
                    _=throttle_ticker.tick()=>{
                        for (m,rows) in acc.seal(now(),false){journal.write(m,&rows,now()).context("journal write")?;}
                        journal.tick(now(),false)?;
                        if last_trim.elapsed()>=Duration::from_secs(60){journal.trim(now())?;last_trim=Instant::now();}
                        if last_report.elapsed()>=Duration::from_secs(10){
                            sample.report(&acc,&journal,&state,if ack{"running"}else{"connecting"});
                            last_report=Instant::now();
                        }
                        ensure!(memory().is_none_or(|m|m<210*MIB),"memory safety ceiling");
                        if (!ack&&connected_at.elapsed()>Duration::from_secs(15))||(ack&&streams.len()>=20&&last_frame.elapsed()>Duration::from_secs(30))||
                            connected_at.elapsed()>Duration::from_secs(84_600)||(settings.continuous&&now()>=next_manifest_check){break;}
                    }
                    msg=ws.next()=>{
                        let msg=match msg{Some(Ok(m))=>m,Some(Err(e))if ws_denied(&e)=>bail!("access_or_rate_limit_websocket"),
                            Some(Err(_))|None=>break};
                        last_frame=Instant::now();
                        match msg{
                            Message::Text(text)=>{
                                let recv=now();
                                let envelope:Envelope=serde_json::from_str(text.as_str()).context("stream schema")?;
                                if let Some(t)=envelope.data{
                                    if ack{acc.ingest(&t,recv)?;}else{acc.counts.pre_ack_frames+=1;}
                                }else{
                                    let v:Value=serde_json::from_str(text.as_str())?;
                                    ensure!(v.get("id").and_then(Value::as_u64)==Some(1)&&v.get("result")==Some(&Value::Null),"unexpected subscription response");
                                    ensure!(!ack,"duplicate acknowledgement");
                                    ack=true;acc.connected(recv);delay=1;
                                    merge(&state,json!({"phase":"running"}));
                                }
                            }
                            Message::Ping(_)=>{if !matches!(timeout(Duration::from_secs(5),ws.flush()).await,Ok(Ok(()))){break;}},
                            Message::Pong(_)=>{},
                            Message::Close(_)=>break,
                            _=>bail!("unexpected non-text frame"),
                        }
                    }
                }
            }
            acc.counts.reconnects+=1;acc.disconnected();
            merge(&state,json!({"phase":"reconnecting"}));
            let _=timeout(Duration::from_secs(1),ws.close(None)).await;
            // bounded delay including deadline/stop checks
            for _ in 0..delay{if now()>=settings.end||stop.load(Ordering::Relaxed){break 'outer;}sleep(Duration::from_secs(1)).await;}
            delay=(delay*2).min(60);
        }
        Ok(())
    }.await;
    acc.disconnected();
    let flush = if outcome.is_ok() { (|| -> Result<()> {
        for (m, rows) in acc.seal(now(), true) {
            journal.write(m, &rows, now())?;
        }
        journal.tick(now(),true)?;
        Ok(())
    })() } else { Ok(()) };
    let final_result = outcome.and(flush);
    sample.report(
        &acc,
        &journal,
        &state,
        if final_result.is_ok() {
            "finished"
        } else {
            "halted"
        },
    );
    merge(
        &state,
        json!({"finished_ms":now(),"halt_reason":final_result.as_ref().err().map(|e|format!("{e:#}"))}),
    );
    print_summary(&state);
    final_result
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    if args == ["--status"] {
        let port: u16 = env::var("PORT").unwrap_or_else(|_| "8080".into()).parse()?;
        let token = env::var("STATUS_TOKEN")?;
        ensure!(!token.is_empty(), "STATUS_TOKEN required");
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(5))
            .build()?;
        let response = client
            .get(format!("http://127.0.0.1:{port}/status"))
            .bearer_auth(token)
            .send()
            .await?
            .error_for_status()?;
        println!("{}", response.text().await?);
        return Ok(());
    }
    ensure!(args.is_empty(), "unsupported argument");
    // Only the ring provider is enabled in the locked dependency graph.
    // rustls selects it automatically.
    let boot = format!(
        "{:032x}",
        (now() as u128) << 32 | std::process::id() as u128
    );
    let state = Arc::new(Mutex::new(
        json!({"schema":"jackal-rust-capacity-v3","boot_id":boot,"phase":"idle","production_routable":false}),
    ));
    let stop = Arc::new(AtomicBool::new(false));
    let ss = stop.clone();
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            let mut sig = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("signal");
            tokio::select! {_=tokio::signal::ctrl_c()=>{},_=sig.recv()=>{}}
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
        ss.store(true, Ordering::Relaxed);
    });
    let token = env::var("STATUS_TOKEN").unwrap_or_default();
    let port = env::var("PORT").unwrap_or_else(|_| "8080".into()).parse()?;
    let focus:Focus=Arc::new(Mutex::new(Default::default()));
    let enabled=env::var("ENABLE_DATA_API").as_deref()==Ok("1");
    let data_token=env::var("DATA_TOKEN").unwrap_or_default();
    ensure!(!enabled||data_token.len()>=32,"DATA_TOKEN must have at least 32 characters");
    start_http(state.clone(), stop.clone(), token, port,api::Gateway::new(api::root(),data_token,focus.clone(),enabled))?;
    if env::var("ENABLE_LOAD_TEST").as_deref()==Ok("1") || env::var("ENABLE_CONTINUOUS").as_deref()==Ok("1") {
        let result = match Settings::from_env() {
            Ok(cfg) => run(cfg, state.clone(), stop.clone(), boot,focus).await,
            Err(e) => Err(e),
        };
        if let Err(e) = result {
            merge(
                &state,
                json!({"phase":"halted","halt_reason":format!("{e:#}")}),
            );
            print_summary(&state);
        }
    } else {
        print_summary(&state);
    }
    while !stop.load(Ordering::Relaxed) {
        sleep(Duration::from_millis(500)).await;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn combined_frame_and_ack() {
        let s = r#"{"stream":"btcusdt@aggTrade","data":{"e":"aggTrade","s":"BTCUSDT","a":123,"T":1700000000000,"p":"100.00","q":"0.125","m":false,"st":1}}"#;
        let e: Envelope = serde_json::from_str(s).unwrap();
        let t = e.data.unwrap();
        assert_eq!(t.symbol, "BTCUSDT");
        assert_eq!(t.id, 123);
        assert!(
            serde_json::from_str::<Envelope>(r#"{"id":1,"result":null}"#)
                .unwrap()
                .data
                .is_none()
        );
        assert!(serde_json::from_str::<Envelope>(
            r#"{"data":{"e":"aggTrade","s":"BTCUSDT","a":1,"T":1,"p":"1","q":"2","m":"false"}}"#
        )
        .is_err());
    }
    #[test]
    fn utc_and_auth_helpers() {
        assert_eq!(parse_utc("2026-12-21T00:00:00Z").unwrap(), 1797811200000);
        assert!(parse_utc("2026-12-21T00:00:00+05:30").is_err());
        assert!(safe_equal(b"abc", b"abc"));
        assert!(!safe_equal(b"abc", b"abd"));
        assert!(!safe_equal(b"abc", b"abcd"));
    }
}
