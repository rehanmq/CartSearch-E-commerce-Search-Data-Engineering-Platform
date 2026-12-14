from contextlib import asynccontextmanager
from decimal import Decimal
from pathlib import Path
import time
from typing import Annotated, Literal
from uuid import UUID, uuid4

from fastapi import FastAPI, HTTPException, Query, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from .domain import analyze, clean
from .generate import event
from .index import check_encoder
from .rank import rerank, score
from .settings import DSN, ENCODER
from .vectors import embed

SEARCH = Path(__file__).with_name("search.sql").read_text()
LATENCY = Histogram("cart_search_seconds", "Server search latency including failures",
                    buckets=(.01, .025, .05, .1, .2, .4, .8, 1.6, 3.2, 6.4, 15, 30))
TOTAL = Counter("cart_queries", "Successful tracked searches")
EMPTY = Counter("cart_zero", "Tracked searches without results")
CLICKS = Counter("cart_clicks", "First accepted clicks per request")
ERRORS = Counter("cart_errors", "Failed retrievals")
POOL = ConnectionPool(DSN, min_size=1, max_size=6, timeout=5, open=False,
                      kwargs={"options": "-c statement_timeout=15000"})


@asynccontextmanager
async def lifespan(_):
    POOL.open(wait=True)
    with POOL.connection() as conn:
        if not check_encoder(conn):
            raise RuntimeError("Run the initial pipeline")
    embed(["warmup"], ENCODER)
    yield
    POOL.close()


app = FastAPI(title="CartSearch", version="1.0", lifespan=lifespan)
Facet = Annotated[str | None, Query(max_length=60)]
Visitor = Annotated[str, Query(pattern=r"^[A-Za-z0-9_-]{1,64}$")]


@app.get("/health")
def health():
    with POOL.connection() as conn:
        row = conn.execute("""SELECT generation, published_at, encoder, manifest->'counts'
                             FROM publications ORDER BY generation DESC LIMIT 1""").fetchone()
    if not row:
        raise HTTPException(503, "No active catalog")
    return dict(generation=row[0], published_at=row[1], encoder=row[2], counts=row[3])


@app.get("/metrics", include_in_schema=False)
def metrics():
    return Response(content=generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


def enqueue(conn, record):
    conn.execute("INSERT INTO outbox(payload) VALUES (%s)", (Jsonb(record),))


@app.get("/search")
def search(q: Annotated[str, Query(min_length=1, max_length=160)],
           k: Annotated[int, Query(ge=1, le=50)] = 10,
           category: Facet = None, brand: Facet = None, color: Facet = None,
           max_price: Annotated[Decimal | None, Query(gt=0, le=1000000)] = None,
           in_stock: bool = False, track: bool = True, visitor: Visitor = "anonymous"):
    query = analyze(q)
    if not query or len(query.split()) > 16:
        raise HTTPException(422, "Supply 1 to 16 searchable tokens")
    rid = uuid4() if track else None
    user = str(rid) if visitor == "anonymous" else visitor
    with LATENCY.time(), ERRORS.count_exceptions():
        args = dict(query=query, terms=list(dict.fromkeys(query.split())),
                    vector=str(embed([query], ENCODER)[0]), threshold=.32,
                    category=clean(category) if category else None,
                    brand=clean(brand) if brand else None, color=clean(color) if color else None,
                    budget=max_price, stock=in_stock)
        with POOL.connection() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(SEARCH, args)
                rows = rerank(cur.fetchall(), k)
            if track:
                shown = [r["product_id"] for r in rows]
                conn.execute("INSERT INTO requests(request_id,user_id,query,shown) VALUES(%s,%s,%s,%s)",
                             (rid, user, query, shown))
                enqueue(conn, event(str(rid), user, int(time.time()), "search", query, shown))
        if track:
            TOTAL.inc()
            if not rows:
                EMPTY.inc()
        for row in rows:
            row["score"] = round(score(row), 6)
        return dict(request_id=rid, query=query, results=rows)


@app.post("/events/{kind}")
def action(kind: Literal["click", "purchase"], request_id: UUID, product_id: int):
    with POOL.connection() as conn:
        row = conn.execute("""SELECT user_id,query,shown,clicked,purchased FROM requests
                              WHERE request_id=%s FOR UPDATE""", (request_id,)).fetchone()
        if not row or product_id not in row[2]:
            raise HTTPException(404, "Unknown impression")
        if row[3] is not None and row[3] != product_id:
            raise HTTPException(409, "Only the first click is attributed")
        if kind == "purchase" and row[3] is None:
            raise HTTPException(409, "A matching click must come first")
        if (kind == "click" and row[3] is not None) or (kind == "purchase" and row[4]):
            return {"accepted": False, "duplicate": True}
        conn.execute("UPDATE requests SET clicked=%s,purchased=%s WHERE request_id=%s",
                     (product_id, kind == "purchase", request_id))
        enqueue(conn, event(str(request_id), row[0], int(time.time()), kind, row[1], [product_id]))
    if kind == "click":
        CLICKS.inc()
    return {"accepted": True}
