"""One immutable lake snapshot, then one transactional serving publication."""
import json
import time
from uuid import uuid4

from .settings import LAKE, SPARK_MASTER


def spark_session():
    from pyspark.sql import SparkSession
    builder = (SparkSession.builder.appName("cartsearch")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "8")
               .config("spark.ui.enabled", "false"))
    if SPARK_MASTER:
        builder = builder.master(SPARK_MASTER)
    return builder.getOrCreate()


def run():
    from pyspark.sql import functions as F
    from . import transforms as t
    from .index import publish, writer_lock

    with writer_lock() as conn:
        run_id = uuid4().hex
        spark = spark_session()
        spark.sparkContext.setLogLevel("WARN")
        paths = {}
        counts = {}
        try:
            def save(frame, table, keys):
                path = f"{LAKE}/{table}/run={run_id}"
                frame.write.mode("errorifexists").parquet(path)
                saved = spark.read.parquet(path)
                t.unique(saved, keys)
                counts[table] = saved.count()
                paths[table] = path
                return saved

            def read(name, schema):
                return t.decode(spark.read.parquet(f"{LAKE}/bronze/{name}"), schema)

            raw = read("catalog", t.PRODUCT)
            events = read("events", t.EVENT)
            as_of = int(time.time())
            products = save(t.catalog(raw), "silver/products", ["product_id"])
            if not counts["silver/products"] or counts["silver/products"] != raw.select("product_id").distinct().count():
                raise t.QualityError("catalog cardinality mismatch")
            sessions = save(t.sessions(events, as_of), "silver/events", ["event_id"])
            if counts["silver/events"] != events.select("event_id").distinct().count():
                raise t.QualityError("event loss")
            query_dim, session_dim = t.dimensions(sessions)
            save(query_dim, "gold/queries", ["query"])
            save(session_dim, "gold/sessions", ["session_id"])
            facts = save(t.exposures(sessions, products, as_of), "gold/impressions",
                         ["request_id", "product_id"])
            features, pairs = t.gold(products, facts)
            features = save(features, "gold/products", ["product_id"])
            pairs = save(pairs, "gold/pairs", ["query", "product_id"])
            for frame in [features, pairs]:
                t.require(frame, F.expr("""ctr BETWEEN 0 AND 1 AND conversion_rate BETWEEN 0 AND 1
                          AND purchases <= clicks AND clicks <= impressions AND popularity >= 0"""),
                          "invalid feature distribution")
            if counts["silver/products"] != counts["gold/products"]:
                raise t.QualityError("Gold lost products")
            expected = sessions.where("kind='search'").selectExpr("sum(size(products)) AS n").first().n or 0
            if counts["gold/impressions"] != expected:
                raise t.QualityError("fact count mismatch")
            for frame in [features, pairs]:
                if (frame.selectExpr("sum(impressions) AS n").first().n or 0) != expected:
                    raise t.QualityError("lost or inflated impressions")
            audit = dict(run_id=run_id, as_of=as_of, paths=paths, counts=counts,
                         inputs={"catalog": sorted(raw.inputFiles()),
                                 "events": sorted(events.inputFiles())})
            publish(conn, (r.asDict() for r in features.toLocalIterator()),
                    (r.asDict() for r in pairs.toLocalIterator()), audit)
            print(json.dumps(audit), flush=True)
            return audit
        finally:
            spark.stop()


if __name__ == "__main__":
    run()
