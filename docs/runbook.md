# Local operations and verification

## Boot and inspect

Use `make up` with Docker Desktop running. The first build fetches PySpark, a JRE and other wheels. The first MiniLM run also downloads model weights. The optional `make schedule` starts a local Prefect server and a single concurrent hourly deployment. The materialization flow retries once after 90 seconds. Manual and scheduled runs use the same publisher lock.

```bash
docker compose ps -a
docker compose logs --tail=100 bootstrap consumer relay
docker compose exec db psql -U cart -d cart -c "SELECT generation, published_at, encoder, manifest->'counts' FROM publications ORDER BY generation DESC LIMIT 1"
docker compose exec db psql -U cart -d cart -c "SELECT count(*) AS pending, min(created_at) AS oldest FROM outbox"
docker compose exec db psql -U cart -d cart -c "SELECT product_id, version, inventory, ctr, cvr, popularity FROM product WHERE product_id=1"
docker compose exec broker rpk group describe lake-v1 -X brokers=broker:9092
```

On a fresh default dataset, expect 50,000 Silver and Gold products, 37,365 deduplicated events, 125,000 Gold impressions and 77,422 query-product pairs. These counts are calculated from the generator before live traffic. The first Kafka consumer group may take a few seconds to join. The API uses one Uvicorn worker and a pool of up to six database connections.

## Acceptance checks

| Check | Exercise | Expected outcome |
|---|---|---|
| Readiness | `make up` then `curl -fsS localhost:8000/health` | A publication generation, timestamp, encoder and counts |
| Filtering | `curl -fsS 'localhost:8000/search?q=running+shoes&color=red&category=sports&in_stock=true&track=false'` | Every item is red, in stock and in sports. The request ID is null. |
| Live freshness | Run `make simulate` then repeat the product 1 SQL check | Version matches the simulator and inventory is 73 before any batch job |
| Replay safety | Run `make integration` on a disposable stack | Duplicate delivery is harmless, a stale write loses, an unclicked purchase is rejected and an accepted click is counted once |
| Reconciliation | Compare `/health` before and after `make refresh` | Generation advances, current inventory survives and impressions reconcile |
| Data quality | Run `make check` | Spark fixtures reject invalid prices, orphan actions, bad currencies, missing brands and conflicting versions |
| Relevance | Run `make evaluate` before adding interactions | JSON includes encoder, generation, NDCG, MRR, recall, abstention and end-to-end sequential p95 |
| Orchestration | Run `make schedule`, open Prefect, trigger the deployment | One new successful flow run and a higher generation |

The integration test changes the demo database and lake. For isolation, use a separate Compose project name and free host ports. CI runs the integration suite with 1,000 products and the concept encoder. Run a second test with MiniLM weights before claiming neural retrieval performance.

## Monitoring

Prometheus scrapes every five seconds. Graph `cart:p95_seconds:5m`, `cart:zero_rate:5m` and `cart:ctr:5m`. The first estimates server-side latency from histogram buckets, including untracked retrieval calls. The latter two use tracked searches. A late click can cross a measurement window, so short-window CTR is a proxy and can exceed one. Use Gold for request-attributed reporting. The API suppresses access logs and avoids raw query labels. Inspect `cart_errors_total` and the `CartSearchDown` alert as well.

## Failure handling

- **Bad Bronze input** — Find the failed rule in the pipeline logs. The manifest lists the source files of each successful run. The `rejected` table records invalid live product offsets. Event validation occurs in Spark. Preserve original Bronze bytes. For a corrupt historical feed, rebuild a clean input prefix from known-good records plus corrections, review counts, then repoint the job. A corrected row alone cannot remove a malformed earlier record from a full scan.
- **Interrupted refresh** — A run directory alone does not mean a valid publication. Read the latest committed manifest. Failed staging leaves the previous serving transaction intact. Retry `make refresh` after resolving the fault. Prior lake runs remain available for investigation. There is no automatic rollback command.
- **Broker outage** — Tracked requests remain in the transactional outbox. Check backlog age and restart the relay after connectivity returns. Inspect consumer lag before assuming that features are fresh. A product may be visible before its interactions reach Gold.
- **Embedding download failure** — Check outbound network access. For a weight-free test use a fresh Compose project with `ENCODER=concept`. A different encoder needs a full reindex in an isolated database. Do not mix vector spaces.
- **Resource pressure** — Reduce the fixture size on a fresh project, retain two local Spark threads or reduce to one, and stop the optional scheduler while investigating. Full refreshes create immutable run folders. Plan retention and compaction before running continually.
- **Stopping** — `make down` preserves all named volumes. Repeated bootstrap on the same UTC date and fixture size reuses seed files. A subsequent date creates a new dated activity feed. Use a fresh project for comparable benchmark runs.

## Production boundaries

The Compose environment has one local broker, demo database privileges, no end-user authentication and no disaster-recovery automation. It is a reference implementation. Before serving real traffic, separate DDL, publishing, consuming and API database roles, require private networking and TLS, authenticate clients, rate-limit requests, and source secrets from a managed secret store. Keep query strings and user identifiers out of external logs. Define retention and deletion policies for search text, user IDs, outbox data and snapshots.

For sustained volume, replace full-history rebuilds with partition-aware incremental processing and explicit late-arrival handling. Add schema evolution, tombstones, versioned FX rates, file compaction and a reviewed quarantine/replay process. Materialize embeddings incrementally and replace the single-driver COPY path when it becomes the bottleneck. Pin image digests, dependency hashes and model revisions after integration verification. Exercise restore, backlog, concurrent load and relevance regression tests against agreed service objectives.
