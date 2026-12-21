import gzip
import json
import tempfile
import unittest
from pathlib import Path
from loadtest import Accumulator, Journal, CapacityExceeded, units, discover, partition, digest, config_time

M = 1700000040000
# Align event timestamps to minute
M = M // 60000 * 60000
SPEC = {"BTCUSDT": (2, 3, 1), "ETHUSDT": (2, 3, 1)}


def trade(a, ts, p="100.00", q="0.125", sell=False, symbol="BTCUSDT"):
    return {"e":"aggTrade", "s":symbol, "a":a, "T":ts, "p":p, "q":q, "m":sell}


class Tests(unittest.TestCase):
    def test_exact(self):
        self.assertEqual(units("1.230000", 3), 1230)
        for v in ("1.0001", "-1", "1e4", "nan", "1."):
            with self.assertRaises(ValueError): units(v, 3)

    def test_universe(self):
        def row(name, status="TRADING", contract="PERPETUAL"):
            return dict(symbol=name, status=status, contractType=contract, quoteAsset="USDT",
                        marginAsset="USDT", quantityPrecision=3,
                        filters=[dict(filterType="PRICE_FILTER", tickSize="0.0100"),
                                 dict(filterType="LOT_SIZE", stepSize="0.001")])
        spec=discover({"symbols":[row("BTCUSDT"),row("币安USDT"),row("OLDUSDT","BREAK"),row("QUSDT",contract="CURRENT_QUARTER")]})
        self.assertEqual(set(spec),{"BTCUSDT","币安USDT"})
        self.assertEqual(spec["BTCUSDT"],(2,3,1))
        self.assertEqual(digest(spec),digest(dict(reversed(list(spec.items())))))

    def test_shards(self):
        spec={f"S{i}USDT":(2,3,1) for i in range(520)}
        a,b=partition(spec,0,2),partition(spec,1,2)
        self.assertEqual(len(a)+len(b),520)
        self.assertFalse(a.keys() & b.keys())
        self.assertEqual(set(a)|set(b),set(spec))
        self.assertEqual(partition(dict(reversed(list(spec.items()))),0,2),a)

    def test_aggregation(self):
        a=Accumulator(SPEC)
        a.connected(M-1)
        a.trade(trade(1,M+10),M+11)
        a.trade(trade(2,M+20,p="100.01",q="0.250",sell=True),M+21)
        a.trade(trade(3,M+30,q="0.125"),M+31)
        a.trade(trade(3,M+30,q="0.125"),M+31)
        self.assertEqual(a.seal(M+60000),[])
        ((minute,[r]),)=a.seal(M+65000)
        self.assertEqual(minute,M)
        self.assertEqual((r["buy"],r["sell"],r["quote"],r["count"]),(250,250,5000250,3))
        self.assertEqual(r["levels"],[[10000,250,0,2],[10001,0,250,1]])
        self.assertEqual(r["quality"],"partial")
        self.assertEqual(a.bins,0)
        a.trade(trade(4,M+60001),M+60002)
        self.assertEqual(a.seal(M+125000)[0][1][0]["quality"],"observed_contiguous")

    def test_gap(self):
        a=Accumulator(SPEC)
        a.connected(M-1)
        a.trade(trade(1,M+1),M+2)
        a.trade(trade(4,M+2),M+3)
        a.trade(trade(3,M+2),M+4)
        self.assertEqual(a.metrics["missing_id_count"],2)
        self.assertEqual(a.metrics["out_of_order"],1)
        self.assertEqual(a.seal(M+65000)[0][1][0]["quality"],"partial")
        a.trade(trade(5,M+10),M+65001)
        self.assertEqual(a.metrics["late_after_seal"],1)

    def test_disconnect(self):
        a=Accumulator(SPEC)
        a.connected(M-1)
        a.trade(trade(1,M+1),M+2)
        a.seal(M+65000)
        a.trade(trade(2,M+60001),M+65010)
        a.disconnect()
        a.connected(M+65011)
        a.trade(trade(3,M+65012),M+65013)
        self.assertEqual(a.seal(M+125000)[0][1][0]["quality"],"partial")

    def test_capacity_stop(self):
        a=Accumulator(SPEC,global_cap=1)
        a.connected(M-1)
        a.trade(trade(1,M+1),M+2)
        with self.assertRaises(CapacityExceeded):
            a.trade(trade(2,M+2,p="100.01"),M+3)
        self.assertEqual(a.seal(M+65000)[0][1][0]["quality"],"partial")

    def test_schema(self):
        a=Accumulator(SPEC)
        with self.assertRaises(ValueError):
            a.trade(dict(trade(1,M+1),m="true"),M+2)
        with self.assertRaises(ValueError):
            a.trade(dict(trade(1,M+1),st=2),M+2)

    def test_journal_roundtrip_retention(self):
        with tempfile.TemporaryDirectory() as d:
            j=Journal(d,cap=1000000,free_floor=0,max_age_ms=80000)
            j.write(M,[{"symbol":"BTCUSDT","count":1,"levels":[[100,1,2,1]]}],M+65000)
            p=j.files()[0]
            with gzip.open(p,"rt") as f:
                self.assertEqual(json.loads(f.readline())["levels"],[[100,1,2,1]])
            j.write(M+60000,[{"symbol":"BTCUSDT","count":1,"levels":[]}],M+125000)
            self.assertFalse(p.exists())
            self.assertEqual(j.evicted,1)
            self.assertEqual(len(j.files()),1)
            self.assertFalse(list(Path(d).glob("*.tmp")))

    def test_incomplete_finish(self):
        a=Accumulator(SPEC)
        a.connected(M-1)
        a.trade(trade(1,M+1),M+2)
        self.assertEqual(a.seal(M+2,finish=True)[0][1][0]["quality"],"partial")

    def test_time(self):
        self.assertEqual(config_time("2026-12-21T00:00:00Z"),1797811200000)
        with self.assertRaises(ValueError): config_time("2026-12-21T00:00:00")

if __name__=="__main__": unittest.main()
