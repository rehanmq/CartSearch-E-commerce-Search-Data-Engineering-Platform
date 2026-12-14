"""DataFrame-only transformations. Epoch seconds and USD are canonical."""
from pyspark.sql import Window, functions as F
from .domain import ALIASES, COLOR_PATTERN, FX, STOP

PRODUCT = """product_id BIGINT, title STRING, description STRING, category STRING,
             brand STRING, price STRING, currency STRING, inventory INT, version BIGINT"""
EVENT = """event_id STRING, request_id STRING, user_id STRING, kind STRING,
           event_time BIGINT, query STRING, products ARRAY<BIGINT>"""


class QualityError(ValueError):
    pass


def require(frame, predicate, name):
    bad = frame.where(~F.coalesce(predicate, F.lit(False))).limit(1)
    if bad.count():
        raise QualityError(name)


def unique(frame, keys):
    if frame.groupBy(*keys).count().where("count > 1").limit(1).count():
        raise QualityError(f"duplicate key {keys}")


def decode(frame, schema):
    return frame.select(F.from_json(F.col("payload").cast("string"), schema,
                                    {"mode": "FAILFAST"}).alias("record")).select("record.*")


def clean_text(name):
    return F.trim(F.regexp_replace(F.lower(F.col(name)), "[^a-z0-9]+", " "))


def clean_query():
    mapping = F.create_map(*[F.lit(v) for item in ALIASES.items() for v in item])
    terms = F.filter(F.split(clean_text("query"), " "), lambda x: ~x.isin(sorted(STOP)))
    return F.concat_ws(" ", F.transform(terms, lambda x: F.coalesce(mapping[x], x)))


def catalog(raw):
    require(raw, F.col("price").rlike(r"^[0-9]{1,12}(?:[.][0-9]{1,4})?$"), "invalid decimal price")
    fx = F.create_map(*[F.lit(x) for item in FX.items() for x in item])
    clean = raw.select("product_id", "version", "inventory",
                       *[clean_text(c).alias(c) for c in ("title", "brand", "description", "category")],
                       F.round(F.col("price").cast("decimal(16,4)") * fx[F.col("currency")],
                               2).cast("decimal(12,2)").alias("price_usd"))
    clean = clean.withColumn("color", F.regexp_extract("title", COLOR_PATTERN, 1)).cache()
    require(clean, F.expr("""product_id > 0 AND version > 0 AND title <> '' AND color <> ''
         AND brand <> '' AND category <> '' AND description <> ''
         AND inventory BETWEEN 0 AND 1000000 AND price_usd > 0 AND price_usd <= 1000000"""),
            "invalid catalog row or unsupported FX")
    versions = clean.dropDuplicates()
    unique(versions, ["product_id", "version"])
    window = Window.partitionBy("product_id").orderBy(F.desc("version"))
    return versions.withColumn("rn", F.row_number().over(window)).where("rn = 1").drop("rn")


def sessions(raw, as_of):
    events = raw.withColumn("query", clean_query()).dropDuplicates().cache()
    require(events, F.expr("""event_id <> '' AND request_id <> '' AND user_id <> ''
       AND kind IN ('search','click','purchase') AND query <> ''
       AND size(products) <= 100 AND size(products) = size(array_distinct(products))
       AND (kind = 'search' OR size(products) = 1)
       AND forall(products, p -> p IS NOT NULL AND p > 0) AND event_time > 0""")
       & (F.col("event_time") <= as_of + 300), "invalid search event")
    unique(events, ["event_id"])
    win = Window.partitionBy("user_id").orderBy("event_time", "event_id")
    prev = F.lag("event_time").over(win)
    new = F.when(prev.isNull() | (F.col("event_time") - prev >= 1800), 1).otherwise(0)
    return (events.withColumn("boundary", new)
            .withColumn("session_no", F.sum("boundary").over(win.rowsBetween(Window.unboundedPreceding, 0)))
            .withColumn("session_id", F.sha2(F.concat_ws("|", "user_id", "session_no"), 256))
            .drop("boundary", "session_no"))


def exposures(events, products, as_of):
    searches = events.where("kind='search'")
    unique(searches, ["request_id"])
    expanded = events.select("request_id", "user_id", "query", "kind", "event_time",
                             F.posexplode("products").alias("rank_index", "product_id"))
    facts = expanded.groupBy("request_id", "user_id", "query", "product_id").agg(
        F.max(F.when(F.col("kind") == "search", F.col("rank_index")+1)).alias("position"), *[
        F.min(F.when(F.col("kind") == action, F.col("event_time"))).alias(action)
        for action in ("search", "click", "purchase")]).cache()
    require(facts, F.expr("""search IS NOT NULL AND (click IS NULL OR click >= search)
            AND (purchase IS NULL OR (click IS NOT NULL AND purchase >= click))"""),
            "orphan or out-of-order funnel event")
    if facts.join(products, "product_id", "left_anti").limit(1).count():
        raise QualityError("unknown product in impressions")
    return (facts.join(searches.select("request_id", "session_id"), "request_id")
            .withColumn("clicked", F.col("click").isNotNull().cast("int"))
            .withColumn("converted", F.col("purchase").isNotNull().cast("int"))
            .withColumn("weight", F.when(F.col("click").isNull(), 0.).otherwise(
                F.pow(F.lit(.5), F.greatest(F.lit(0), as_of - F.col("click")) / 604800.))))


def aggregate(facts, *keys):
    return (facts.groupBy(*keys).agg(F.count("*").alias("impressions"),
            F.sum("clicked").alias("clicks"), F.sum("converted").alias("purchases"),
            F.sum("weight").alias("popularity"))
            .withColumn("ctr", F.col("clicks") / F.col("impressions"))
            .withColumn("conversion_rate", F.when(F.col("clicks") > 0,
                        F.col("purchases") / F.col("clicks")).otherwise(0.))
            .withColumn("ctr_smoothed", (F.col("clicks")+1)/(F.col("impressions")+10))
            .withColumn("cvr_smoothed", (F.col("purchases")+1)/(F.col("clicks")+20)))


def gold(products, facts):
    pairs = aggregate(facts, "query", "product_id")
    features = (products.join(aggregate(facts, "product_id"), "product_id", "left")
                .fillna(dict(impressions=0, clicks=0, purchases=0, popularity=0.,
                             ctr=0., conversion_rate=0., ctr_smoothed=.1, cvr_smoothed=.05)))
    return features, pairs


def dimensions(events):
    query = events.where("kind='search'").groupBy("query").agg(
        F.count("*").alias("searches"),
        F.sum((F.size("products") == 0).cast("int")).alias("empty_searches"))
    session = events.groupBy("session_id", "user_id").agg(
        F.min("event_time").alias("started_at"), F.max("event_time").alias("ended_at"),
        F.count("*").alias("event_count"))
    return query, session
