import math
import unittest
from decimal import Decimal

from cartsearch.domain import analyze, normalize, usd
from cartsearch.evaluate import cases, metrics
from cartsearch.generate import product, traffic
from cartsearch.rank import bm25, rerank, score
from cartsearch.vectors import concept, embed, semantic_text


class DomainTests(unittest.TestCase):
    def test_cleaning(self):
        self.assertEqual(analyze(" The GREY, Sneakers! "), "gray running shoes")
        self.assertEqual(analyze("wireles HEADPHONS"), "wireless headphones")
        self.assertEqual(analyze("!!!"), "")

    def test_money(self):
        self.assertEqual(usd("10.25", "GBP"), Decimal("12.92"))
        self.assertEqual(usd("10.25", "EUR"), Decimal("11.07"))
        with self.assertRaises(KeyError):
            usd("100", "UNK")

    def test_reject_malformed(self):
        for patch in [{"price": "0"}, {"inventory": -1}, {"version": 0},
                      {"title": "no hue"}, {"description": ""}]:
            with self.assertRaises(ValueError):
                normalize(product(1) | patch)

    def test_fixture_cardinality(self):
        titles = {product(pid)["title"] for pid in range(1, 50001)}
        self.assertEqual(len(titles), 50000)
        self.assertEqual(len({semantic_text(t.strip()) for t in titles}), 10000)

    def test_replay(self):
        args = (200, 100, 42, 1800000000, "a")
        events = list(traffic(*args))
        self.assertEqual(events, list(traffic(*args)))
        self.assertEqual(len(events), len({e["event_id"] for e in events}))
        requests = {}
        for e in events:
            request = requests.setdefault(e["request_id"], {})
            if e["kind"] == "search":
                self.assertEqual(len(set(e["products"])), 5)
            else:
                self.assertIn(e["products"][0], request["search"])
            if e["kind"] == "purchase":
                self.assertEqual(e["products"], request["click"])
            request[e["kind"]] = e["products"]
        self.assertEqual(len(requests), 100)


class RankingTests(unittest.TestCase):
    def test_embedding(self):
        v, other = embed(["sprinting", "running shoes"], "concept")
        self.assertEqual(len(v), 384)
        self.assertAlmostEqual(sum(x*x for x in v), 1.)
        self.assertEqual(v, other)
        self.assertNotEqual(v, concept("tent"))

    def test_bm25(self):
        self.assertAlmostEqual(bm25(1, 3, 20, 10, 10), math.log(6))
        self.assertGreater(bm25(2, 1, 20, 10, 10), bm25(1, 3, 20, 20, 10))

    def test_ranking(self):
        row = dict(product_id=1, inventory=0, ctr=.1, cvr=.05, popularity=0.,
                   pair_ctr=.1, bm25=1., cosine=.5)
        for key in ("inventory", "ctr", "cvr", "popularity", "pair_ctr"):
            self.assertGreater(score(row | {key: 1}), score(row))
        self.assertEqual(rerank([row | {"product_id": 3}, row], 1), [row])
        self.assertEqual(score(row | dict(bm25=0, cosine=0, popularity=9999)), 0.)

    def test_graded_positions(self):
        ndcg, rr, recall = metrics([4, 1, 3], {1, 2})
        self.assertAlmostEqual(ndcg, (1 / math.log2(3)) / (1 + 1/math.log2(3)))
        self.assertEqual((rr, recall), (.5, .5))
        self.assertEqual(metrics([], {1}), (0, 0, 0))

    def test_judgments(self):
        suite = list(cases())
        self.assertEqual(len({c.query for c in suite}), 63)
        self.assertEqual(sum(not c.relevant for c in suite), 3)
        for case in suite:
            for pid in case.relevant:
                row = normalize(product(pid))
                self.assertTrue(case.query.startswith(row["brand"] + " " + row["color"]))


if __name__ == "__main__":
    unittest.main()
