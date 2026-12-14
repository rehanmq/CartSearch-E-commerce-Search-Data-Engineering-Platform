# Moving CartSearch to Google Cloud

This is a migration design. No cloud infrastructure is provisioned by this repository.

| Local component | GCP target | Integration boundary and remaining work |
|---|---|---|
| Parquet volume | Cloud Storage | Set `LAKE_URI=gs://BUCKET/cartsearch`. Arrow resolves the filesystem and Spark uses the Cloud Storage connector. Configure identities, object retention and conditional creation for concurrent writers. |
| Redpanda | Managed Service for Apache Kafka | Set `KAFKA_BOOTSTRAP_SERVERS`, `PRODUCT_TOPIC`, `EVENT_TOPIC` and non-secret librdkafka properties via `KAFKA_OPTIONS` JSON. Provision topics outside the local bootstrap. Configure VPC routing, TLS and a supported SASL identity with renewable credentials. |
| Local Spark | Dataproc / managed Spark batch | Ship the Python package and SQL files, use a matching Python/Spark runtime and set `SPARK_MASTER` to the empty string to inherit the cluster master. Remove the local loopback Spark binding. Submit the batch entry point with a workload identity. |
| PostgreSQL 16 | Cloud SQL for PostgreSQL with vector extension | Inject `DATABASE_URL` through Secret Manager. Use private connectivity or an authenticated connector. Verify extension availability, provision schema separately and size total API connections across instances. |
| FastAPI | Cloud Run service | Use a serving-only image with cached, pinned MiniLM weights. Start Uvicorn on `0.0.0.0` using the injected `PORT`. Configure startup checks, access policy, maximum instances and concurrency relative to the database pool. |
| Consumer and outbox relay | Always-on GKE workloads | Maintain Kafka group membership separately from request-driven API instances. Scale consumers to partitions. Monitor relay backlog, duplicate delivery and commit failures. |
| Prefect | Prefect deployment with a cloud worker | Replace the local Spark call with a managed batch submission and monitor completion before acknowledging success. Preserve the publication lock and retry semantics. |
| Prometheus | Managed Service for Prometheus and Cloud Monitoring | Configure scraping, alerts, log redaction and dashboards for lag, publication age and p95. |

## Cutover sequence

1. Establish a private staging environment, least-privilege service identities and a replayable test slice. Validate compatibility of PyArrow, the Spark connector and the database extension.
2. Backfill a dedicated bucket prefix and a separate serving database. Compare row counts, null rates, impression totals, vector dimensions and product versions with local results.
3. Replay duplicate, stale and late events. Confirm the last valid index remains searchable when a quality gate fails. Verify credential refresh and database recovery.
4. Shadow an agreed query set with tracking disabled. Test capacity, latency, filtered recall, ranking quality and cost under representative concurrency. Promote only after the thresholds are met. Retain the prior service revision and database for rollback.

Use the provider documentation for the [Spark Cloud Storage connector](https://cloud.google.com/dataproc/docs/concepts/connectors/cloud-storage), [Kafka authentication](https://cloud.google.com/managed-service-for-apache-kafka/docs/authentication-kafka), [PostgreSQL extensions](https://cloud.google.com/sql/docs/postgres/extensions) and [Cloud Run container configuration](https://cloud.google.com/run/docs/configuring/services/containers).
