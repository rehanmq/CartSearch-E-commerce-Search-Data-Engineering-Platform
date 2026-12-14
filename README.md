# CartSearch | E-commerce Search Data Engineering

**Python 3.12 · PySpark · Kafka / Redpanda · Parquet · PostgreSQL 16 · pgvector · FastAPI · Prefect · Prometheus**

CartSearch turns product feeds and shopper interactions into a searchable catalog. A price or stock change reaches the serving table through Kafka. Search impressions, clicks and purchases take a second path through PySpark, where they become ranking features. A publication transaction connects the two paths without replacing fresher inventory.

The included generator produces **50,000 distinct SKUs**, 20 product types, 10 brands, three currencies and **125,000 impressions** from 25,000 searches. All data is synthetic. The project runs locally and has a [GCP migration plan](docs/gcp.md).

## Try a search with Python alone

From the repository root, use Python 3.12 or newer. No packages or model download are needed for these commands.

```bash
python3 -m cartsearch.demo "wireles headphons" "sprinting" "xqzzl"
make test
make benchmark
```

The demo prints the top three results for BM25 and a deterministic concept-vector reference. Try `sprinting` to see how a query with no exact matches can retrieve running shoes. Docker uses MiniLM by default.

## Architecture

```mermaid
flowchart TD
    Feed["Catalog and historical activity"] --> B
    Sim["Live simulator"] --> K["Redpanda · products.v1 and events.v1"]
    K --> C["Kafka consumer"]
    C -->|"Raw bytes and offsets"| B["Bronze · append-only Parquet by ingest date"]
    C -->|"Higher product versions only"| PG
    B --> S["Silver · catalog and sessionized events"]
    S --> G["Gold · impression facts, dimensions and features"]
    P["Prefect · hourly"] -.->|"Runs PySpark refresh"| S
    G --> Q{"Quality gates pass?"}
    Q -->|"Yes"| I["MiniLM, COPY staging and transaction"]
    Q -->|"No"| X["Stop and keep prior publication"]
    I --> PG["PostgreSQL 16 · GIN terms and pgvector"]
    PG -->|"BM25 and cosine candidates"| A["FastAPI · feature reranking"]
    A -->|"Tracked search, click or purchase"| O["PostgreSQL outbox"]
    O -->|"Relay"| K
    M["Prometheus"] -->|"Scrape metrics"| A
```

**Why one search database?** PostgreSQL holds the metadata, tokens, vectors and ranking features together. [The SQL scorer](cartsearch/search.sql) computes Okapi BM25 directly, including document frequency and length normalization. An array GIN index supports token overlap. Exact cosine retrieval scans eligible vectors after applying facets. This design favors inspectable results and a single publication transaction on a laptop. Its cost grows with catalog size. The [design notes](docs/design.md) explain when to move retrieval to a dedicated search service.

## Measured reference benchmark

One sequential run on Apple Silicon, Python 3.12.15. The [raw result](benchmarks/reference.json) covers 60 positive queries and 3 no-match controls. Labels come from SKU attributes independently of the click generator. Each positive query has 5 or 25 relevant products.

| Retriever | NDCG@10 | MRR@10 | Recall@10 | Positive queries with no results | Correct empty controls | p95 per query |
|---|---:|---:|---:|---:|---:|---:|
| BM25 | 0.90440 | 0.91667 | 0.71000 | 0% | 3/3 | 18.91 ms |
| BM25 + concept vectors + features | 0.99016 | 0.98611 | 0.79667 | 0% | 3/3 | 103.33 ms |

Including the controls, both had a **4.76% zero-result rate**. Average Recall@10 has an upper bound of 0.80 here since 20 queries each have 25 valid SKUs. The reference vocabulary shares retail concepts with this synthetic fixture, which makes the task easier. These figures describe in-memory Python retrieval, exclude index construction and cannot establish MiniLM quality, API latency or customer impact. Use `make evaluate` to measure the running API on a fresh 50k catalog. See the [evaluation protocol](docs/design.md#evaluation).

## Start the full stack

Use Docker Desktop with Compose v2 and Make. Start with 4 CPUs, 8 GiB Docker memory and 15 GiB free disk as a planning estimate. No host JDK or Kafka installation is needed. First use downloads images, Python dependencies and the MiniLM weights.

```bash
cp .env.example .env
make up
curl -fsS http://localhost:8000/health
curl -fsS 'http://localhost:8000/search?q=wireles+headphons&category=audio&in_stock=true&max_price=200&k=5'
```

The bootstrap service creates tables and topics, seeds Bronze, builds the lake snapshots and publishes the index. The API, relay and consumer start after a successful publication. Follow progress in another terminal with `docker compose logs -f bootstrap`. For a smaller first run, set `PRODUCT_COUNT=1000`, `SEARCH_COUNT=300` and `ENCODER=concept` in a **fresh** environment. Use separate volumes for different dataset sizes and encoders.

| Goal | Command or URL |
|---|---|
| Explore API parameters and responses | [Swagger UI](http://localhost:8000/docs) |
| See publication generation and row counts | [Health](http://localhost:8000/health) |
| Inspect raw metrics or graph recording rules | [Metrics](http://localhost:8000/metrics) · [Prometheus](http://localhost:9090) |
| Measure hybrid search without generating training events | `make evaluate` |
| Publish 10 product updates and 100 searches plus actions | `make simulate` |
| Rebuild features after Kafka delivery | `make refresh` |
| Enable hourly runs at minute 15 UTC | `make schedule` · [Prefect](http://localhost:4200) |
| Run pytest with Spark in the application image | `make check` |
| Verify HTTP → outbox → Kafka → Parquet → Spark → SQL | `make integration` after `make up` |
| Stop services while retaining volumes | `make down` |

### Follow one shopper through the pipeline

Run this from the host with the full stack up. A tracked search stores the list of products shown. Each action must refer to that original request and product. The demo attributes one click and one subsequent purchase per request.

```bash
python3 - <<'PY'
import json
from urllib.parse import urlencode
from urllib.request import urlopen
base = "http://localhost:8000"
with urlopen(base + "/search?q=sneakers&visitor=demo42&in_stock=true") as response:
    result = json.load(response)
item = result["results"][0]
print(item["title"], item["score"])
args = urlencode(dict(request_id=result["request_id"], product_id=item["product_id"]))
for action in ["click", "purchase"]:
    with urlopen(base + "/events/" + action + "?" + args, data=b"") as response:
        print(action, response.read().decode())
PY
```

Wait for the consumer to land the events, then run `make refresh`. Inspect the new generation at `/health`. The [runbook](docs/runbook.md) includes SQL checks and recovery steps.

## Repository guide

| Location | Responsibility |
|---|---|
| [generate.py](cartsearch/generate.py), [stream.py](cartsearch/stream.py), [lake.py](cartsearch/lake.py) | Fixture data, Kafka producer, relay, consumer and immutable Bronze writes |
| [transforms.py](cartsearch/transforms.py), [pipeline.py](cartsearch/pipeline.py), [schedule.py](cartsearch/schedule.py) | Spark transformations, quality gates, audit manifest and orchestration |
| [schema.sql](cartsearch/schema.sql), [index.py](cartsearch/index.py), [search.sql](cartsearch/search.sql) | Serving schema, version guards, COPY staging, filters and retrieval |
| [domain.py](cartsearch/domain.py), [vectors.py](cartsearch/vectors.py), [rank.py](cartsearch/rank.py) | Shared analyzer, vector spaces and scoring |
| [api.py](cartsearch/api.py), [ops](ops) | HTTP routes, counters, histogram and alert |
| [evaluate.py](cartsearch/evaluate.py), [tests](tests), [CI](.github/workflows/ci.yml) | Relevance judgments, regression tests and Docker verification |
| [Data model](docs/design.md), [operations](docs/runbook.md), [GCP](docs/gcp.md) | Design decisions, limitations and deployment plan |

**Verification status.** The Python reference benchmark, CLI and ten core tests ran locally. The Docker suite, MiniLM endpoint and cloud deployment still require verification in their target environments. This repository is intended for a local portfolio demonstration. Keep it on loopback until the controls in the runbook are in place.
