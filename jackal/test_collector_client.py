import unittest,tempfile,sqlite3,gzip,hashlib,json
from pathlib import Path
from collector_client import *
S=1800000000000
B="a"*32
def record(start=S,interval=15*M,profile=True,quality="observed_contiguous",first=1):
    return {"interval_ms":interval,"observed_minutes":interval//M,"profile_available":profile,
      "row":{"symbol":"BTCUSDT","minute_ms":start,"price_scale":2,"qty_scale":16,"tick_units":1,
      "open":100,"high":101,"low":100,"close":101,"open_ms":start+1,"close_ms":start+interval-1,
      "buy":30,"sell":20,"quote":5030,"count":4,"first_id":first,"last_id":first+3,"quality":quality,
      "levels":[[100,10,10,2],[101,20,10,2]] if profile else []}}
def segment(r):
    b=gzip.compress((json.dumps(r)+"\n").encode());h=hashlib.sha256(b).hexdigest();s=r["row"]["minute_ms"]
    return {"id":f"minute-{s:013}-{B}-000001-{h}.jsonl.gz","sha256":h,"bytes":len(b),"start_ms":s},b
class ClientTest(unittest.TestCase):
    def test_sync_checksum_conservation_and_conflict(self):
        with tempfile.TemporaryDirectory() as d:
            db=open_db(Path(d)/"cache.db");r=record();e,data=segment(r)
            self.assertEqual(ingest(db,0,B,"profile",e,data,{"BTCUSDT"}),1)
            with self.assertRaises(ValueError):ingest(db,0,B,"profile",e,data+b"x",{"BTCUSDT"})
            with self.assertRaises(sqlite3.IntegrityError):ingest(db,0,B,"profile",e,data,{"BTCUSDT"})
            self.assertEqual(db.execute("SELECT COUNT(*) FROM rows").fetchone()[0],1)
            db.close()
    def test_query_profile_and_gaps(self):
        r=record();q=summarize([r],"profile",S,S+15*M,True)
        self.assertEqual(q["quality"],"observed_contiguous_not_reconciled");self.assertEqual(q["profile"]["poc"],101)
        self.assertEqual(q["delta_units"],10);self.assertEqual(q["vwap_fraction"],[5030,50])
        self.assertEqual(summarize([r],"profile",S,S+30*M)["quality"],"partial")
        r["profile_available"]=False;r["row"]["levels"]=[]
        self.assertIsNone(summarize([r],"profile",S,S+15*M)["profile"])
    def test_non_overlapping_pressure_fragments(self):
        a=record(S,5*M,first=1);b=record(S+5*M,10*M,first=5)
        validate_record(a,"profile",S,{"BTCUSDT"})
        validate_record(b,"profile",S+5*M,{"BTCUSDT"})
        q=summarize([a,b],"profile",S,S+15*M)
        self.assertEqual(q["quality"],"observed_contiguous_not_reconciled")
        self.assertEqual(q["buy_units"],60)
        self.assertEqual(q["observed_minutes"],15)
        with self.assertRaises(ValueError):summarize([a,a],"profile",S,S+15*M)
    def test_batched_missing_symbol_is_not_zero_observation(self):
        with tempfile.TemporaryDirectory() as d:
            db=open_db(Path(d)/"cache.db")
            base={"schema":"jackal-data-v1","phase":"running","production_routable":False,"coverage_limit":0,"universe_sha256":"same","boot_id":B,"universe_count":2,"assigned_count":1}
            with db:
                for shard,sym in [(0,"BTCUSDT"),(1,"ETHUSDT")]:
                    db.execute("INSERT INTO manifests VALUES(?,?)",(shard,json.dumps(dict(base,shard=shard,assigned_symbols=[sym]))))
            r=record(S,5*M,False);e,b=segment(r);ingest(db,0,B,"flow",e,b,{"BTCUSDT"})
            q=cards(db,S,S+5*M,"flow")
            self.assertEqual(q["requested_count"],2);self.assertEqual(q["observed_count"],1)
            missing=next(c for c in q["cards"] if c["symbol"]=="ETHUSDT")
            self.assertEqual(missing["quality"],"unavailable");self.assertIsNone(missing["delta_fraction"]);self.assertIsNone(missing["buy_units"])
            db.close()
    def test_invalid_row(self):
        r=record();r["row"]["quote"]=5031
        with self.assertRaises(ValueError):validate_record(r,"profile",S,{"BTCUSDT"})
    def test_manifest_overlap(self):
        base={"schema":"jackal-data-v1","phase":"running","production_routable":False,"coverage_limit":0,"universe_sha256":"same","boot_id":B,"universe_count":2,"assigned_count":1}
        a=dict(base,shard=0,assigned_symbols=["BTCUSDT"]);b=dict(base,shard=1,assigned_symbols=["ETHUSDT"])
        validate_manifests([a,b]);b["assigned_symbols"]=["BTCUSDT"]
        with self.assertRaises(ValueError):validate_manifests([a,b])
    def test_daily_archive(self):
        day=S//DAY*DAY
        with tempfile.TemporaryDirectory() as d:
            db=open_db(Path(d)/"cache.db")
            for i in range(96):
                r=record(day+i*15*M,first=1+i*4);e,b=segment(r);ingest(db,0,B,"profile",e,b,{"BTCUSDT"})
            # archive_day requires a closed historical day; use explicit historical fixture
            import collector_client
            old=collector_client.time.time
            try:
                collector_client.time.time=lambda:(day+DAY+1000)/1000
                q=archive_day(db,0,B,"BTCUSDT",day)
                self.assertEqual(q["quality"],"observed_contiguous_not_reconciled")
            finally:collector_client.time.time=old
            r=summarize(records(db,0,B,"daily","BTCUSDT",day,day+DAY),"daily",day,day+DAY)
            self.assertEqual(r["buy_units"],30*96);self.assertEqual(r["observed_minutes"],1440)
            db.close()
if __name__=="__main__":unittest.main()
