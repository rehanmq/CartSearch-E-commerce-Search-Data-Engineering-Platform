# Data model and ranking design

## Gold star schema

Each impression records one product shown in one request. An empty search contributes to query statistics without creating an artificial product impression. The query-product aggregate is a second fact table at a different grain.

```mermaid
erDiagram
    PRODUCTS ||--o{ IMPRESSIONS : displayed
    QUERIES ||--o{ IMPRESSIONS : issued
    SESSIONS ||--o{ IMPRESSIONS : contains
    QUERIES ||--o{ PAIRS : aggregates
    PRODUCTS ||--o{ PAIRS : aggregates
    PRODUCTS {
        bigint product_id PK
        bigint version
        string category
        string brand
        string color
        decimal price_usd
        int inventory
        double ctr_smoothed
        double popularity
    }
    QUERIES {
        string query PK
        bigint searches
        bigint empty_searches
    }
    SESSIONS {
        string session_id PK
        string user_id
        bigint started_at
        bigint ended_at
    }
    IMPRESSIONS {
        string request_id PK
        bigint product_id PK,FK
        string session_id FK
        string query FK
        int position
        bigint search
        bigint click
        bigint purchase
        double weight
    }
    PAIRS {
        string query PK,FK
        bigint product_id PK,FK
        bigint impressions
        bigint clicks
        bigint purchases
        double ctr_smoothed
    }
```

These are Parquet datasets under `gold/<table>/run=<uuid>`. Spark checks the keys. PostgreSQL stores only the serving projection in `product` and `query_product`. Product metadata uses latest-version semantics. Historical price at exposure time would require a slowly changing dimension or the served price in each impression.

## From a source record to a feature

| Layer | Contract | Validation or recovery |
|---|---|---|
| Bronze | `bronze/{catalog,events}/ingest_date=YYYY-MM-DD` contains raw bytes, source topic, partition, offset and UTC arrival time | Feed entries use offset and partition −1. Hidden temporary files become visible only after closing. Local creation uses an atomic, no-overwrite hard link. |
| Silver products | Explicit JSON schema, latest positive version per ID, lowercase ASCII terms, title-derived color, decimal USD and on-hand units | Fail on invalid records, unsupported FX, conflicting versions, missing attributes, negative inventory or prices outside (0, 1,000,000]. |
| Silver events | Deduplicate event IDs, normalize aliases, order by epoch second and event ID, start a new session at a 30-minute gap | Reject conflicting IDs, future skew over five minutes, duplicate shown IDs and invalid actions. A stable pseudonymous visitor enables cross-request sessions. |
| Gold impressions | Explode result positions and attribute the earliest matching click and purchase to the request, shopper, query and product | Require a valid product and an impression before a click, then a click before a purchase. Assign the original search session. |
| Gold products and pairs | Aggregate counts, raw rates, smoothed rates and decayed click weights | Reconcile impression counts against the source lists in both aggregates. Left join products for cold starts. |
| Publication | Copy into session-local PostgreSQL tables, then merge catalog versions, refresh features and pairs, and insert the manifest in one transaction | A session advisory lock serializes publishers. Older batch and Kafka versions cannot regress stock. Readers continue to use the previous publication if a gate fails. |

EUR and GBP prices use fixture rates of 1.08 and 1.26 USD per unit. Price rounding is half up to two decimal places. Replace the fixture with effective-dated exchange rates for real feeds. The generator uses whole product snapshots, strictly increasing integer versions and no deletion messages. Marking stock zero keeps the item searchable unless the in-stock filter is set.

## Delivery semantics

The API inserts the displayed IDs and an outbox message in the same transaction. A relay locks pending rows and deletes them after Kafka acknowledgments. The consumer writes the raw microbatch, commits valid live product changes, then commits Kafka offsets. A crash can replay raw messages. Silver collapses identical events and product versions. This is at-least-once delivery with idempotent serving updates. A malformed record stays in Bronze and blocks the scheduled publication until the source issue is addressed. See [failure handling](runbook.md).

## Ranking

1. Normalize punctuation and case, expand curated aliases and repair known misspellings. Numeric model identifiers stay lexical. The semantic encoder uses title text without the final numeric series.
2. Apply category, brand, color, maximum price and stock constraints to both candidate paths. Compute corpus statistics globally. For each distinct query token, BM25 adds `ln(1 + (N - df + 0.5)/(df + 0.5)) × tf × 2.2 / (tf + 1.2 × (0.25 + 0.75 × length / mean_length))`.
3. Union the best 100 lexical and best 100 cosine candidates. Require cosine ≥ 0.32 for a semantic contribution. Use the same 384-dimensional encoder for product and query. Model identity is checked at startup.
4. The base score is `0.58 × BM25/(BM25 + 4) + 0.42 × max(0, cosine)`. Multiply by `1 + 0.07 CTR + 0.03 CVR + 0.05 popularity_scaled + 0.05 pair_CTR + 0.08 in_stock`. Break ties by ascending product ID. These weights are explicit initial choices.
5. Gold retains raw CTR = clicks / impressions and post-click conversion = purchases / clicks. Zero-denominator raw rates default to zero. Serving CTR uses `(clicks + 1)/(impressions + 10)` and serving CVR uses `(purchases + 1)/(clicks + 20)`. Popularity sums `2^(-age_days/7)` over clicked impressions and scales to `min(1, ln(1 + sum)/5)`. A new product starts with CTR 0.10, CVR 0.05 and no popularity.

The two retrieval paths share a single SQL snapshot. Computing document frequencies and exact cosine for every query makes correctness easy to inspect at this scale. Profile with `EXPLAIN (ANALYZE, BUFFERS)` before optimizing. If throughput or corpus size demands it, precompute corpus statistics, test HNSW recall under selective filters, and compare a versioned OpenSearch index against this baseline. Avoid independent dual writes. Publish index changes from an outbox and gate cutover on count, freshness and relevance checks.

## Evaluation

The deterministic fixture has 20 product types × 10 brands × 10 colors × 5 lines × 5 model numbers. Seed 42 yields 25,000 searches, 10,809 clicks and 1,556 purchases. The reference builds the product and pair features independently in Python using a fixed clock. The Docker path computes them in Spark using the run timestamp.

Each product type has three judged queries. A specific literal and a paraphrase each have five relevant IDs. A broader query has 25. Judgments use the SKU coordinates and never use click outcomes. Binary NDCG discounts gains by log base 2 of rank plus one. MRR uses the first relevant result within ten, zero for a miss. Recall divides hits by all relevant IDs. All three metrics are macro-averaged over the 60 positive queries. Three separate unknown terms measure abstention. Zero-result rate is reported both with and without controls. p95 is the nearest-rank observation across 63 sequential requests.

The offline encoder projects curated concepts into deterministic unit vectors. Its vocabulary overlaps the test language. Broad queries have many equivalent answers, and simulated users favor higher positions. This benchmark tests mechanics. For an external evaluation, replace labels with independently graded shopping queries, use temporal feature cutoffs, tune on a separate development split, and report results for tail queries and out-of-stock items. Run the API benchmark with tracking disabled to avoid training on evaluation traffic.

Further reading includes [pgvector](https://github.com/pgvector/pgvector), [FastEmbed model dimensions](https://qdrant.github.io/fastembed/examples/Supported_Models/) and [Spark SQL](https://spark.apache.org/docs/4.0.1/sql-programming-guide.html).
