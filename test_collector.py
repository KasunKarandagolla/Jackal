import unittest
from decimal import Decimal
from collector_core import LocalBook, BookGap, Minutes

class BookTests(unittest.TestCase):
    def test_bridge_and_absolute_updates(self):
        b = LocalBook()
        b.snapshot({"lastUpdateId": 10, "bids": [["99","2"]], "asks": [["101","3"]]})
        self.assertFalse(b.apply({"U": 5, "u": 9, "pu": 4, "b": [], "a": []}))
        self.assertTrue(b.apply({"U": 9, "u": 11, "pu": 8, "b": [["99","0"],["98","4"]], "a": []}))
        self.assertEqual(b.sample(1,2)["best_bid"], "98")
        b.apply({"U": 12, "u": 13, "pu": 11, "b": [["98","5"]], "a": []})
        self.assertEqual(b.bids[Decimal(98)], Decimal(5))

    def test_gap_rejected(self):
        b = LocalBook()
        b.snapshot({"lastUpdateId": 10, "bids": [], "asks": []})
        with self.assertRaises(BookGap):
            b.apply({"U": 11, "u": 12, "pu": 10, "b": [], "a": []})
        b.apply({"U": 10, "u": 11, "pu": 9, "b": [], "a": []})
        with self.assertRaises(BookGap):
            b.apply({"U": 14, "u": 15, "pu": 13, "b": [], "a": []})

    def test_unsynced_and_crossed(self):
        b = LocalBook()
        b.snapshot({"lastUpdateId": 1, "bids": [["102","1"]], "asks": [["101","1"]]})
        self.assertIsNone(b.sample(1,2))
        b.apply({"U": 1, "u": 2, "pu": 0, "b": [], "a": []})
        with self.assertRaises(BookGap):
            b.sample(1,2)

class MinuteTests(unittest.TestCase):
    def test_sides_bins_gap(self):
        out = []
        m = Minutes("BTCUSDT", "1", out.append)
        def t(i, ts, maker):
            m.trade({"a":i,"T":ts,"p":"100.5","q":"2","m":maker}, ts)
        t(1, 60001, False)
        t(2, 60002, True)
        t(2, 60002, True)
        t(3, 120001, False)
        t(5, 120002, True)
        t(6, 180001, False)
        m.finish()
        self.assertEqual(out[0]["buy_base"], Decimal(2))
        self.assertEqual(out[0]["sell_base"], Decimal(2))
        self.assertEqual(out[0]["levels"][0]["price_bin_low"], "100")
        self.assertEqual(out[1]["quality"], "partial")
        self.assertEqual(out[2]["quality"], "partial")

    def test_invalid_and_truncation(self):
        out = []
        m = Minutes("ETHUSDT", "0.1", out.append, max_bins=1)
        m.trade({"a":1,"T":60001,"p":"1","q":"1","m":False}, 1)
        m.trade({"a":2,"T":60002,"p":"2","q":"1","m":False}, 2)
        m.finish()
        self.assertTrue(out[0]["bins_truncated"])
        with self.assertRaises(ValueError):
            m.trade({"a":3,"T":60003,"p":"NaN","q":"1","m":False}, 3)

if __name__ == "__main__":
    unittest.main()
