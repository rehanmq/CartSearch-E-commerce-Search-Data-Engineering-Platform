"""Bulk COPY and version guards isolate Kafka writes from batch cutovers."""
from contextlib import contextmanager
from itertools import batched
from pathlib import Path

import psycopg
from psycopg.types.json import Jsonb

from .domain import document, normalize
from .settings import DSN, ENCODER
from .vectors import embed, semantic_text

COLUMNS = "product_id,version,title,category,brand,color,price_usd,inventory,terms,embedding"
UPDATE = """ ON CONFLICT (product_id) DO UPDATE SET
    version=excluded.version,title=excluded.title,category=excluded.category,
    brand=excluded.brand,color=excluded.color,price_usd=excluded.price_usd,
    inventory=excluded.inventory,terms=excluded.terms,embedding=excluded.embedding
    WHERE excluded.version > product.version"""


def init():
    with psycopg.connect(DSN) as conn:
        conn.execute(Path(__file__).with_name("schema.sql").read_text())


@contextmanager
def writer_lock():
    with psycopg.connect(DSN, autocommit=True) as conn:
        if not conn.execute("SELECT pg_try_advisory_lock(851203)").fetchone()[0]:
            raise RuntimeError("Another publisher is active")
        check_encoder(conn)
        yield conn


def check_encoder(conn):
    row = conn.execute("SELECT encoder FROM publications ORDER BY generation DESC LIMIT 1").fetchone()
    if row and row[0] != ENCODER:
        raise RuntimeError("Encoder mismatch. Rebuild in a fresh database.")
    return bool(row)


def prepared(rows):
    cache = {}
    for batch in batched(rows, 1024):
        texts = [semantic_text(row["title"]) for row in batch]
        missing = list(dict.fromkeys(text for text in texts if text not in cache))
        if missing:
            cache.update(zip(missing, embed(missing, ENCODER), strict=True))
        for row, text in zip(batch, texts, strict=True):
            yield (*(row[c] for c in COLUMNS.split(",")[:-2]), document(row).split(),
                   str(cache[text]), row.get("ctr_smoothed", .1), row.get("cvr_smoothed", .05),
                   row.get("popularity", 0.))


def upsert_live(conn, messages):
    rows = sorted([normalize(m) for m in messages], key=lambda r: r["product_id"])
    if rows:
        if not check_encoder(conn):
            raise RuntimeError("Publish base catalog before starting the consumer")
        with conn.cursor() as cur:
            cur.executemany(f"INSERT INTO product ({COLUMNS}) VALUES "
                            "(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::vector)" + UPDATE,
                            (r[:10] for r in prepared(rows)))


def publish(conn, rows, pairs, audit):
    # Session-local stage tables. HTTP readers see the old snapshot during embedding.
    with conn.cursor() as cur:
        cur.execute("CREATE TEMP TABLE stage (LIKE product INCLUDING DEFAULTS)")
        cur.execute("CREATE TEMP TABLE stage_pairs (LIKE query_product)")
        with cur.copy(f"COPY stage ({COLUMNS},ctr,cvr,popularity) FROM STDIN") as copy:
            for row in prepared(rows):
                copy.write_row(row)
        with cur.copy("COPY stage_pairs (query,product_id,pair_ctr) FROM STDIN") as copy:
            for row in pairs:
                copy.write_row((row["query"], row["product_id"], row["ctr_smoothed"]))
        with conn.transaction():
            cur.execute(f"INSERT INTO product ({COLUMNS}) SELECT {COLUMNS} FROM stage "
                        "ORDER BY product_id" + UPDATE)
            cur.execute("""UPDATE product p SET ctr=s.ctr,cvr=s.cvr,popularity=s.popularity
                FROM stage s WHERE p.product_id=s.product_id""")
            cur.execute("DELETE FROM query_product")
            cur.execute("INSERT INTO query_product SELECT * FROM stage_pairs")
            cur.execute("INSERT INTO publications(encoder,manifest) VALUES (%s,%s)",
                        (ENCODER, Jsonb(audit)))
        cur.execute("ANALYZE product")
        cur.execute("ANALYZE query_product")


if __name__ == "__main__":
    init()
