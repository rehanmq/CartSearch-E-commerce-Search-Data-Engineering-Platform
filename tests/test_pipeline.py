import json
from datetime import datetime, timezone

import pytest
from pyspark.sql import functions as F

from cartsearch import transforms as t
from cartsearch import lake
from cartsearch.domain import normalize
from cartsearch.generate import product, event
from cartsearch.pipeline import spark_session


@pytest.fixture(scope="module")
def spark():
    session = spark_session()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def read(spark, rows, schema):
    src = spark.createDataFrame([(json.dumps(r).encode(),) for r in rows], "payload binary")
    return t.decode(src, schema)


def test_lake_replay(tmp_path, monkeypatch, spark):
    monkeypatch.setattr(lake, "LAKE", str(tmp_path))
    first = lake.append("catalog", [lake.envelope(product(1))], "file1")
    second = lake.append("catalog", [lake.envelope(product(2))], "file1")
    assert first == second
    day = datetime.now(timezone.utc).date().isoformat()
    assert f"ingest_date={day}" in first
    assert t.decode(spark.read.parquet(first), t.PRODUCT).first().product_id == 1


def test_batch_stream_parity(spark):
    current = [product(i, 2) for i in range(1, 21)]
    rows = current + [product(1), current[0]]
    result = t.catalog(read(spark, rows, t.PRODUCT))
    assert [r.asDict() for r in result.orderBy("product_id").collect()] == list(map(normalize, current))


@pytest.mark.parametrize("patch", [{"inventory": -1}, {"price": "0"}, {"currency": "X"},
                                    {"brand": None}, {"product_id": None}])
def test_bad_feed(spark, patch):
    with pytest.raises(t.QualityError):
        t.catalog(read(spark, [product(1) | patch], t.PRODUCT))


def test_conflicting_product_versions(spark):
    with pytest.raises(t.QualityError):
        t.catalog(read(spark, [product(1), product(1) | {"inventory": 999}], t.PRODUCT))


def test_sessions_rates_decay_and_cold_start(spark):
    logs = [event("a", "v", 90, "search", "Sneakers", [1, 2]),
            event("a", "v", 100, "click", "Sneakers", [1]),
            event("a", "v", 103, "purchase", "Sneakers", [1]),
            event("b", "v", 1903, "search", "running shoes", [1])]
    as_of = 604900
    sessions = t.sessions(read(spark, logs + [logs[1]], t.EVENT), as_of)
    assert sessions.count() == 4
    assert sessions.select("session_id").distinct().count() == 2
    products = spark.createDataFrame([(1,), (2,), (3,)], "product_id long")
    facts = t.exposures(sessions, products, as_of)
    assert facts.where("product_id = 2").first().position == 2
    features, pairs = t.gold(products, facts)
    r, ignored, cold = features.orderBy("product_id").collect()
    assert r.ctr == .5 and r.conversion_rate == 1 and r.popularity == pytest.approx(.5)
    assert ignored.ctr == 0 and cold.impressions == 0 and cold.ctr_smoothed == .1
    assert pairs.where(F.col("query") == "running shoes").count() == 2


def test_orphan_action_fails_closed(spark):
    logs = [event("a", "u", 1, "click", "tent", [18])]
    events = t.sessions(read(spark, logs, t.EVENT), 100)
    with pytest.raises(t.QualityError):
        t.exposures(events, spark.createDataFrame([(18,)], "product_id long"), 100)
