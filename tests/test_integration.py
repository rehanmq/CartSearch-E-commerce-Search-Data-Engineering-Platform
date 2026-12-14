"""Run inside the Compose network. Writes a request and a versioned product update."""
import time

import httpx
import psycopg
import pytest

from cartsearch.generate import product
from cartsearch.index import upsert_live
from cartsearch.pipeline import run
from cartsearch.settings import DSN, PRODUCTS, ENCODER
from cartsearch.stream import producer, send

pytestmark = pytest.mark.integration


def eventually(check, seconds=90):
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        if check():
            return
        time.sleep(.5)
    pytest.fail("Timed out waiting for consumer")


def test_round_trip():
    with httpx.Client(base_url="http://api:8000", timeout=30) as api, psycopg.connect(
            DSN, autocommit=True) as db:
        health = api.get("/health").raise_for_status().json()
        assert health["counts"]["gold/products"] == PRODUCTS
        assert health["encoder"] == ENCODER
        assert api.get("/search", params={"q": "!!"}).status_code == 422
        assert api.get("/search", params={"q": "headphones", "category": "unknown"}
                       ).raise_for_status().json()["results"] == []
        params = dict(q="sneakers", category="sports", in_stock=True, k=5, visitor="test")
        data = api.get("/search", params=params).raise_for_status().json()
        assert data["query"] == "running shoes" and data["results"]
        assert all(r["category"] == "sports" and r["inventory"] > 0 for r in data["results"])
        pid = data["results"][0]["product_id"]
        action = dict(request_id=data["request_id"], product_id=pid)
        assert api.post("/events/purchase", params=action).status_code == 409
        assert api.post("/events/click", params=action).json()["accepted"]
        assert api.post("/events/click", params=action).json()["duplicate"]
        assert api.post("/events/purchase", params=action).json()["accepted"]
        assert "cart_search_seconds_bucket" in api.get("/metrics").text
        assert api.get("/search", params={"q": "sneakers", "track": False}).json()["request_id"] is None

        # A new version must be visible without a Spark job.
        live = product(1, time.time_ns()) | {"inventory": 341}
        p = producer()
        eventually(lambda: db.execute("SELECT count(*) FROM outbox").fetchone()[0] == 0)
        send(p, "catalog", [live, live])
        eventually(lambda: db.execute("SELECT version FROM product WHERE product_id=1")
                   .fetchone()[0] == live["version"])
        upsert_live(db, [product(1)])
        assert db.execute("SELECT inventory FROM product WHERE product_id=1").fetchone()[0] == 341

        # Poll the Bronze payloads for the actual purchase to avoid cross-topic timing assumptions.
        import pyarrow.dataset as ds
        from cartsearch.settings import LAKE
        needle = (data["request_id"] + "-purchase").encode()

        def recorded():
            dataset = ds.dataset(f"{LAKE}/bronze/events", format="parquet")
            return any(needle in r.as_py() for batch in dataset.to_batches(columns=["payload"])
                       for r in batch.column(0))

        eventually(recorded)
        audit = run()
        assert audit["counts"]["gold/products"] == PRODUCTS
        assert db.execute("SELECT inventory FROM product WHERE product_id=1").fetchone()[0] == 341
        assert api.get("/health").json()["generation"] > health["generation"]
        pairs = ds.dataset(audit["paths"]["gold/pairs"], format="parquet")
        rows = pairs.to_table(filter=(ds.field("product_id") == pid) &
                              (ds.field("query") == "running shoes")).to_pylist()
        assert len(rows) == 1 and rows[0]["purchases"] >= 1
        assert db.execute("SELECT pair_ctr FROM query_product WHERE product_id=%s AND query=%s",
                          (pid, "running shoes")).fetchone()[0] == pytest.approx(rows[0]["ctr_smoothed"])
