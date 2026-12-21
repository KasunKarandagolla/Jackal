"""Standalone Python 3.11+ stdlib client. No LLM calls, exchange keys or trade APIs."""
import argparse
import gzip
import hashlib
import io
import json
import os
import re
import sqlite3
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import zlib

M=60000
DAY=1440*M
LANES={"flow":5*M,"profile":15*M,"benchmark":M,"focus":M,"daily":DAY}
AGE={"flow":30*DAY,"profile":7*DAY,"benchmark":2*DAY,"focus":DAY,"daily":30*DAY}
CAP=16*1024*1024
ID=re.compile(r"minute-(\d{13})-([0-9a-f]{32})-(\d{6})-([0-9a-f]{64})\.jsonl\.gz")
class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,*a,**kw): return None
OPENER=urllib.request.build_opener(NoRedirect())
def require(condition, message):
    if not condition: raise ValueError(message)
def endpoint(shard):
    base=os.environ[f"JACKAL_COLLECTOR_{shard}_URL"].rstrip("/")
    parsed=urllib.parse.urlsplit(base)
    require(parsed.scheme=="https" and parsed.hostname and not parsed.username and not parsed.password and not parsed.query and not parsed.fragment and parsed.path in ("","/"),"HTTPS origin required")
    token=os.environ[f"JACKAL_COLLECTOR_{shard}_TOKEN"]
    require(len(token)>=32,"data token required")
    return base,token
def request(shard,path,body=None,cap=CAP):
    base,token=endpoint(shard)
    for attempt in range(3):
        # Deliberate pacing; server limits requests globally.
        time.sleep(.25 if attempt==0 else attempt)
        req=urllib.request.Request(base+path,headers={"Authorization":"Bearer "+token,"Accept":"application/json" if cap!=CAP else "*/*"},data=None if body is None else json.dumps(body).encode(),method="GET" if body is None else "POST")
        if body is not None: req.add_header("Content-Type","application/json")
        try:
            with OPENER.open(req,timeout=15) as r:
                data=r.read(cap+1)
                require(len(data)<=cap,"response cap")
                return data
        except urllib.error.HTTPError as e:
            if e.code==429 and attempt<2: continue
            raise ValueError(f"shard {shard} HTTP {e.code}") from None
    raise ValueError("request exhausted")
def get_json(shard,path,body=None):return json.loads(request(shard,path,body,2*1024*1024))
def open_db(path):
    db=sqlite3.connect(path,timeout=10)
    # A bounded cache, not an unbounded archive. DELETE journal avoids persistent WAL.
    db.execute("PRAGMA journal_mode=DELETE")
    db.execute("PRAGMA synchronous=FULL")
    pages=db.execute("PRAGMA page_size").fetchone()[0]
    limit=int(os.environ.get("JACKAL_CACHE_MAX_MIB","2048"))
    require(64<=limit<=32768,"cache size bounds")
    require(db.execute("PRAGMA page_count").fetchone()[0]*pages<=limit*1024*1024,"existing cache over configured ceiling")
    db.execute(f"PRAGMA max_page_count={limit*1024*1024//pages}")
    db.executescript("""
      CREATE TABLE IF NOT EXISTS receipts(shard INTEGER,boot TEXT,lane TEXT,id TEXT,digest TEXT,start INTEGER,PRIMARY KEY(shard,boot,lane,id));
      CREATE TABLE IF NOT EXISTS rows(shard INTEGER,boot TEXT,lane TEXT,symbol TEXT,start INTEGER,payload BLOB,PRIMARY KEY(shard,boot,lane,symbol,start));
      CREATE TABLE IF NOT EXISTS manifests(shard INTEGER PRIMARY KEY,body TEXT);
    """)
    return db
def validate_record(record,lane,start,symbols):
    interval=record["interval_ms"];r=record["row"]
    require(type(interval) is int and r["minute_ms"]==start and start%M==0,"window identity")
    if lane=="profile":require(M<=interval<=15*M and interval%M==0 and start+interval<=(start//(15*M)+1)*15*M,"profile fragment bounds")
    else:require(interval==LANES[lane] and start%interval==0,"window interval")
    require(r["symbol"] in symbols and type(record["profile_available"]) is bool and type(record["observed_minutes"]) is int and 1<=record["observed_minutes"]<=interval//M,"symbol/coverage")
    require(r["quality"] in ("partial","observed_contiguous"),"quality")
    require(r["quality"]!="observed_contiguous" or record["observed_minutes"]==interval//M,"false completeness")
    fields=("buy","sell","quote","count","first_id","last_id","open","high","low","close","open_ms","close_ms","tick_units","qty_scale","price_scale")
    require(all(type(r[k]) is int and r[k]>=0 for k in fields),"number type")
    require(0<r["count"] and 0<r["tick_units"] and r["first_id"]<=r["last_id"] and 0<=r["qty_scale"]<=16 and 0<=r["price_scale"]<=16,"number bounds")
    require(r["low"]<=min(r["open"],r["close"])<=max(r["open"],r["close"])<=r["high"] and start<=r["open_ms"]<=r["close_ms"]<start+interval,"OHLC bounds")
    require(lane!="flow" or not record["profile_available"],"flow cannot have profile")
    levels=r["levels"]
    require(isinstance(levels,list) and len(levels)<=200000,"level cap")
    if record["profile_available"]:
        buy=sell=quote=count=last=0
        for p,b,s,n in levels:
            require(all(type(x) is int and x>=0 for x in (p,b,s,n)) and p>last and p%r["tick_units"]==0 and b+s>0 and n>0,"price level")
            buy+=b;sell+=s;quote+=p*(b+s);count+=n;last=p
        require((buy,sell,quote,count)==(r["buy"],r["sell"],r["quote"],r["count"]),"row conservation")
        require(levels and levels[0][0]==r["low"] and levels[-1][0]==r["high"],"price extremes")
    else:require(not levels,"unavailable profile has levels")
    return r
def ingest(db,shard,boot,lane,entry,data,symbols):
    match=ID.fullmatch(entry["id"]);require(match and match[2]==boot and match[4]==entry["sha256"] and int(match[1])==entry["start_ms"],"filename identity")
    require(len(data)==entry["bytes"] and hashlib.sha256(data).hexdigest()==entry["sha256"],"checksum")
    decoded=0;seen=set()
    with db:
        with gzip.GzipFile(fileobj=io.BytesIO(data)) as f:
            while True:
                line=f.readline(8*1024*1024+1)
                if not line:break
                decoded+=len(line);require(len(line)<=8*1024*1024 and decoded<=128*1024*1024,"decoded bound")
                rec=json.loads(line);r=validate_record(rec,lane,entry["start_ms"],symbols)
                require(r["symbol"] not in seen,"duplicate symbol")
                seen.add(r["symbol"]);require(len(seen)<=1024,"row cap")
                db.execute("INSERT INTO rows VALUES(?,?,?,?,?,?)",(shard,boot,lane,r["symbol"],r["minute_ms"],zlib.compress(line,1)))
        require(bool(seen),"empty segment")
        db.execute("INSERT INTO receipts VALUES(?,?,?,?,?,?)",(shard,boot,lane,entry["id"],entry["sha256"],entry["start_ms"]))
    return len(seen)
def validate_manifests(ms):
    require(len(ms)==2 and {m["shard"] for m in ms}=={0,1},"wrong shards")
    require(all(m["schema"]=="jackal-data-v1" and m["phase"] in ("running","reconnecting","finished","halted") and m["production_routable"] is False and m["coverage_limit"]==0 and m["universe_sha256"] and re.fullmatch("[0-9a-f]{32}",m["boot_id"]) for m in ms),"incompatible manifests")
    a,b=(set(m["assigned_symbols"]) for m in ms)
    require(not a&b and len(a|b)==ms[0]["universe_count"]==ms[1]["universe_count"] and ms[0]["universe_sha256"]==ms[1]["universe_sha256"] and all(len(set(m["assigned_symbols"]))==m["assigned_count"] for m in ms),"inconsistent universe")
def sync(db,limit):
    ms=[get_json(s,"/v1/manifest") for s in (0,1)]
    validate_manifests(ms)
    results=[]
    with db:
        for m in ms:db.execute("INSERT OR REPLACE INTO manifests VALUES(?,?)",(m["shard"],json.dumps(m)))
    for m in ms:
        shard=m["shard"];boot=m["boot_id"];symbols=set(m["assigned_symbols"])
        for lane in ("flow","profile","benchmark","focus"):
            last=db.execute("SELECT MAX(id) FROM receipts WHERE shard=? AND boot=? AND lane=?",(shard,boot,lane)).fetchone()[0]
            cursor=last or "";n=0;pages=0;missing=0
            while n<limit and pages<32:
                page=get_json(shard,f"/v1/catalog/{lane}"+(f"?after={cursor}" if cursor else ""))
                require(page["boot_id"]==boot and page["lane"]==lane,"collector restarted")
                pages+=1
                for entry in page["entries"]:
                    eid=entry["id"];match=ID.fullmatch(eid)
                    require(match and match[2]==boot and match[4]==entry["sha256"] and 0<entry["bytes"]<=CAP,"catalog entry")
                    old=db.execute("SELECT digest FROM receipts WHERE shard=? AND boot=? AND lane=? AND id=?",(shard,boot,lane,eid)).fetchone()
                    if old:require(old[0]==entry["sha256"],"receipt conflict");continue
                    # Segment might age out between catalog and GET: explicit gap, never invent data.
                    try:data=request(shard,f"/v1/segment/{lane}/{eid}")
                    except ValueError as e:
                        if "HTTP 404" in str(e):missing+=1;continue
                        raise
                    ingest(db,shard,boot,lane,entry,data,symbols);n+=1
                    if n>=limit:break
                cursor=page["next"]
                if not cursor:break
            results.append({"shard":shard,"lane":lane,"new_segments":n,"evicted_before_fetch":missing,"limited":n==limit or pages==32})
    # Archive closed UTC days once the corresponding profile lane is caught up.
    # Never join different boots. Partial archives remain explicitly partial.
    archived=failed=0
    day_now=int(time.time()*1000)//DAY*DAY
    for m in ms:
        shard=m["shard"];boot=m["boot_id"]
        if any(x["shard"]==shard and x["lane"]=="profile" and x["limited"] for x in results):continue
        groups=db.execute("SELECT symbol,(start/?)*? AS day,COUNT(*) FROM rows WHERE shard=? AND boot=? AND lane='profile' AND start<? AND start>=? GROUP BY symbol,day",(DAY,DAY,shard,boot,day_now,day_now-7*DAY)).fetchall()
        for symbol,day,n in groups:
            old=db.execute("SELECT payload FROM rows WHERE shard=? AND boot=? AND lane='daily' AND symbol=? AND start=?",(shard,boot,symbol,day)).fetchone()
            if old and json.loads(zlib.decompress(old[0])).get("source_records")==n:continue
            try:archive_day(db,shard,boot,symbol,day);archived+=1
            except ValueError:failed+=1
    # Explicit local age policies. SQLite allocated pages are reused, not guaranteed to shrink.
    stamp=int(time.time()*1000)
    with db:
        for lane,age in AGE.items():
            db.execute("DELETE FROM rows WHERE lane=? AND start<?",(lane,stamp-age))
            db.execute("DELETE FROM receipts WHERE lane=? AND start<?",(lane,stamp-age))
    return {"schema":"jackal-sync-v1","results":results,"manifest_boots":[m["boot_id"] for m in ms],"daily_archived":archived,"daily_unavailable":failed,"production_routable":False}
def records(db,shard,boot,lane,symbol,start,end):
    for (blob,) in db.execute("SELECT payload FROM rows WHERE shard=? AND boot=? AND lane=? AND symbol=? AND start>=? AND start<? ORDER BY start",(shard,boot,lane,symbol,start,end)):
        yield json.loads(zlib.decompress(blob))
def summarize(recs,lane,start,end,include_levels=False):
    interval=LANES[lane]
    require(end>start and start%interval==0 and end%interval==0 and end-start<=31*DAY,"query window")
    levels={};buy=sell=quote=count=observed=0;used=0;last=None;quality=True;available=True;grid=None;series=[];first=None;final=None;next_start=start;last_end=None
    for rec in recs:
        r=rec["row"];g=(r["price_scale"],r["qty_scale"],r["tick_units"])
        require(grid is None or grid==g,"mixed grid");grid=g
        if first is None:first=r
        actual=rec["interval_ms"]
        require(r["minute_ms"]>=next_start and r["minute_ms"]+actual<=end,"overlapping or out-of-window record")
        quality &= r["minute_ms"]==next_start and r["quality"]=="observed_contiguous" and (last is None or last+1==r["first_id"])
        next_start=r["minute_ms"]+actual;last_end=next_start
        last=r["last_id"];final=r;used+=1;observed+=rec["observed_minutes"]
        buy+=r["buy"];sell+=r["sell"];quote+=r["quote"];count+=r["count"]
        available &= rec["profile_available"]
        if rec["profile_available"]:
            for p,b,s,n in r["levels"]:
                v=levels.setdefault(p,[0,0,0]);v[0]+=b;v[1]+=s;v[2]+=n
                require(len(levels)<=250000,"query level bound")
        series.append([r["minute_ms"],buy-sell])
    quality &= next_start==end and observed==(end-start)//M
    prof=None;ladder=None
    if available and levels:
        prices=sorted(levels);vol=[sum(levels[p][:2]) for p in prices];total=sum(vol)
        poc=max(range(len(prices)),key=lambda i:vol[i]);lo=hi=poc;captured=vol[poc]
        while captured*100<70*total:
            l=vol[lo-1] if lo else -1;r=vol[hi+1] if hi+1<len(prices) else -1
            if l>=r:lo-=1;captured+=l
            else:hi+=1;captured+=r
        prof={"poc":prices[poc],"val":prices[lo],"vah":prices[hi],"captured_units":captured,"total_units":total,"method":"70pct_occupied_bin_expansion_lower_tie"}
        if include_levels:ladder=[[p,*levels[p]] for p in prices]
    return {"schema":"jackal-local-card-v1","quality":"unavailable" if not used else ("observed_contiguous_not_reconciled" if quality else "partial"),"start_ms":start,"end_ms":end,"interval_ms":interval,"observed_minutes":observed,"expected_minutes":(end-start)//M,"records":used,"grid":grid,"buy_units":buy if used else None,"sell_units":sell if used else None,"delta_units":buy-sell if used else None,"vwap_fraction":[quote,buy+sell] if buy+sell else None,"aggregate_event_count":count if used else None,"first_price_units":first["open"] if first else None,"last_price_units":final["close"] if final else None,"observed_end_ms":last_end,"cvd":series,"profile":prof,"levels":ladder,"profile_available":bool(prof),"production_routable":False}
def archive_day(db,shard,boot,symbol,start):
    require(start%DAY==0 and start+DAY<=int(time.time()*1000),"closed UTC day only")
    recs=list(records(db,shard,boot,"profile",symbol,start,start+DAY))
    source_count=len(recs)
    res=summarize(recs,"profile",start,start+DAY,True)
    if symbol in ("BTCUSDT","ETHUSDT") and (not res["profile_available"] or res["quality"]=="partial"):
        alt=list(records(db,shard,boot,"benchmark",symbol,start,start+DAY))
        if alt:
            other=summarize(alt,"benchmark",start,start+DAY,True)
            if other["profile_available"] and (not res["profile_available"] or other["observed_minutes"]>res["observed_minutes"]):
                recs,res=alt,other
    require(res["records"]>0 and res["profile_available"],"day profile unavailable")
    a=dict(recs[0]["row"]);z=recs[-1]["row"];a.update(minute_ms=start,high=max(x["row"]["high"] for x in recs),low=min(x["row"]["low"] for x in recs),close=z["close"],close_ms=z["close_ms"],last_id=z["last_id"],buy=res["buy_units"],sell=res["sell_units"],quote=res["vwap_fraction"][0],count=res["aggregate_event_count"],levels=res["levels"],quality="observed_contiguous" if res["quality"]=="observed_contiguous_not_reconciled" else "partial")
    item={"interval_ms":DAY,"observed_minutes":res["observed_minutes"],"profile_available":True,"row":a,"source_records":source_count}
    validate_record(item,"daily",start,{symbol})
    # Rebuild deterministically while source data exists; no mixing different boots.
    with db:db.execute("INSERT OR REPLACE INTO rows VALUES(?,?,?,?,?,?)",(shard,boot,"daily",symbol,start,zlib.compress(json.dumps(item,separators=(",",":")).encode(),1)))
    return {"quality":res["quality"],"records":res["records"],"production_routable":False}
def cards(db,start,end,lane,symbols=None):
    ms=[json.loads(row[0]) for row in db.execute("SELECT body FROM manifests ORDER BY shard")]
    validate_manifests(ms)
    owner={sym:m for m in ms for sym in m["assigned_symbols"]}
    if symbols is None:symbols=sorted(owner)
    require(len(symbols)==len(set(symbols)) and all(s in owner for s in symbols),"requested symbol outside universe or duplicate")
    out=[]
    for sym in symbols:
        m=owner[sym];shard=m["shard"];boot=m["boot_id"]
        r=summarize(records(db,shard,boot,lane,sym,start,end),lane,start,end)
        r.pop("cvd");r.pop("levels")
        r.update(symbol=sym,shard=shard,boot_id=boot,lane=lane,source_reported_ms=m.get("reported_ms"),source_phase=m["phase"],source_degraded=m.get("qualification_degraded"))
        # Exact ratio, not arbitrary float or cross-symbol raw-unit comparison.
        r["delta_fraction"]=[r["delta_units"],r["buy_units"]+r["sell_units"]] if r["records"] and r["buy_units"]+r["sell_units"] else None
        out.append(r)
    return {"schema":"jackal-batch-cards-v1","universe_sha256":ms[0]["universe_sha256"],"requested_count":len(symbols),"observed_count":sum(x["records"]>0 for x in out),"cards":out,"production_routable":False}
def main():
    p=argparse.ArgumentParser();p.add_argument("--db",default="jackal_market_cache.sqlite3");sp=p.add_subparsers(dest="cmd",required=True)
    s=sp.add_parser("sync");s.add_argument("--limit",type=int,default=16)
    f=sp.add_parser("focus");f.add_argument("shard",type=int,choices=(0,1));f.add_argument("symbols",nargs="*");f.add_argument("--ttl",type=int,default=3600)
    for cmd in ("market","cards"):
        q=sp.add_parser(cmd);q.add_argument("start",type=int);q.add_argument("end",type=int)
        if cmd=="cards":q.add_argument("symbols",nargs="+");q.add_argument("--lane",choices=LANES,default="profile")
    for cmd in ("query","archive-day"):
        q=sp.add_parser(cmd);q.add_argument("shard",type=int,choices=(0,1));q.add_argument("boot");q.add_argument("symbol");q.add_argument("start",type=int)
        if cmd=="query":q.add_argument("end",type=int);q.add_argument("--lane",choices=LANES,default="profile");q.add_argument("--levels",action="store_true")
    a=p.parse_args()
    if a.cmd=="focus":result=get_json(a.shard,"/v1/focus",{"symbols":a.symbols,"ttl_s":a.ttl})
    else:
        with open_db(a.db) as db:
            if a.cmd=="sync":require(1<=a.limit<=256,"sync limit");result=sync(db,a.limit)
            elif a.cmd=="archive-day":result=archive_day(db,a.shard,a.boot,a.symbol,a.start)
            elif a.cmd=="market":result=cards(db,a.start,a.end,"flow")
            elif a.cmd=="cards":require(1<=len(a.symbols)<=16,"card batch limit");result=cards(db,a.start,a.end,a.lane,a.symbols)
            else:
                result=summarize(records(db,a.shard,a.boot,a.lane,a.symbol,a.start,a.end),a.lane,a.start,a.end,a.levels)
                result.update(shard=a.shard,boot_id=a.boot,symbol=a.symbol,lane=a.lane,**{"source":"binance_usdm_aggtrade"})
    print(json.dumps(result,separators=(",",":")))
if __name__=="__main__":
    try:main()
    except Exception as e:
        print(json.dumps({"error":str(e),"production_routable":False}),file=sys.stderr);sys.exit(1)
