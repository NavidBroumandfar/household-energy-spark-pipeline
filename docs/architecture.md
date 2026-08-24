# Architecture

## Objective and boundaries

The pipeline prepares quality-checked hourly and daily household-energy features for a future forecasting application. It processes a fixed historical snapshot as reproducible batches. The forecasting model, dashboard, cloud deployment, orchestration platform, and real-time streaming path are outside scope.

## System context

```mermaid
flowchart TB
    SOURCE[UCI household power snapshot\n2,075,259 timestamped rows]

    subgraph COMPOSE[Docker Compose boundary]
        INGEST[Python ingest job\nverify - extract - bulk COPY]
        DB[(PostgreSQL 16\nmetadata - raw - curated - quality - mart)]
        SPARK[Apache Spark / PySpark\nclean - type - quarantine - aggregate]
        DELIVER[Python delivery job\nParquet - manifest - checksums]

        INGEST -->|transactional COPY| DB
        DB -->|partitioned JDBC read| SPARK
        SPARK -->|curated + quality + aggregates| DB
        DB -->|versioned aggregate query| DELIVER
    end

    SOURCE -->|HTTPS or local cache| INGEST
    DELIVER --> OUTPUT[Read-only consumer contract\nhourly.parquet - daily.parquet\nmanifest.json - quality-report.json]
```

## Service responsibilities

| Service | Pinned base | Responsibility | Boundary |
|---|---|---|---|
| `db` | `postgres:16.15-alpine3.24` | Durable source metadata, raw records, curated measurements, quarantine evidence, aggregate marts, and processing-run history | Internal Docker network only; persistent named volume |
| `ingest` | `python:3.12.13-slim-bookworm` | Download/cache source, verify SHA-256 and schema, assign deterministic batch ID, and load raw rows with PostgreSQL `COPY` | Only service with outbound source access |
| `transform` | `spark:4.1.2-scala2.13-java17-python3-ubuntu` | Read raw rows through partitioned JDBC, parse timestamps and measurements, preserve missingness, quarantine malformed rows, and calculate hourly/daily aggregates | Runs locally with two Spark execution threads; partition count is configurable |
| `deliver` | Same custom Python image as ingestion | Export aggregate tables to compressed Parquet, calculate file checksums, and emit a versioned manifest and quality report | Writes only to the mounted output directory |
| `verify` | Same custom Python image | Reconcile database stages and delivery files; fail with a non-zero exit code when invariants do not hold | Read-only database access in normal operation |

The PostgreSQL JDBC driver is pinned at `42.7.13` and verified by checksum during the Spark image build.

## Data flow

1. The ingestion job retrieves or reuses the UCI ZIP snapshot and verifies its pinned SHA-256 checksum.
2. It validates the nine-column semicolon-delimited schema and bulk-loads all rows into `raw.household_power` in one database transaction.
3. A source checksum determines the batch UUID. A completed checksum is skipped on rerun, making ingestion idempotent.
4. Spark reads raw records in parallel JDBC partitions based on `source_row`.
5. Spark constructs the event timestamp, safely casts measurements, flags missing values, quarantines malformed records, and writes typed measurements to `curated.household_power`.
6. Spark computes `mart.hourly_energy` and `mart.daily_energy`, including approximate energy consumption, record completeness, power, voltage, and current statistics.
7. The delivery job exports both marts as Zstandard-compressed Parquet and creates a manifest with lineage, schemas, row counts, coverage dates, file sizes, and SHA-256 checksums.
8. The verifier reconciles raw, curated, quarantine, aggregate, run-history, manifest, and output-file evidence.

## Quality attributes

### Reliability

- Pinned source and JDBC-driver checksums.
- Database health check and explicit job dependencies.
- Transactional bulk ingestion and deterministic batch IDs.
- Idempotent completed-snapshot reruns.
- Invalid-record quarantine instead of silent deletion.
- Raw-versus-curated/quarantine row reconciliation.
- Persistent PostgreSQL volume and versioned delivery manifests.

### Scalability

- PostgreSQL `COPY` avoids row-by-row ingestion.
- Spark reads the raw table through configurable JDBC partitions and performs grouped transformations in parallel.
- The transform job is stateless and can be moved from `local[2]` to a multi-worker Spark deployment without changing table or output contracts.
- Hourly and daily marts reduce downstream scan volume.

This is bounded scalability. The current laptop deployment proves Spark transformations and partitioned processing; it does not claim a production cluster or unlimited horizontal scale.

### Maintainability

- Small service-specific modules and stable database/output contracts.
- Pinned images and Python dependencies.
- Docker Compose as the single Infrastructure-as-Code entry point.
- SQL initialization, automated tests, structured logs, a runbook, and architecture decision records.

### Security, governance, and data protection

- PostgreSQL has no host port and is reachable only on an internal network.
- Jobs use a non-administrator database role; credentials come from ignored environment files.
- Containers run as non-root users with read-only root filesystems where practical.
- Raw data and generated outputs remain local and are excluded from Git.
- Source DOI, CC BY 4.0 attribution, checksum, batch ID, transformation version, row counts, and output hashes provide provenance and lineage.
- No identity enrichment is performed. The single-household origin and the possibility of behavioural inference remain documented limitations.

## Trade-offs and limitations

- Spark adds image size, startup time, and configuration overhead for a dataset that fits on one laptop; it is used to demonstrate an appropriate big-data transformation engine and a credible scale-out path.
- A single local Spark driver is easier to reproduce than a multi-worker cluster but does not prove distributed fault tolerance.
- PostgreSQL stores raw and curated data for clear transactional evidence; object storage would be more economical at substantially larger scale.
- The static historical source simulates repeatable batch arrivals rather than providing new monthly observations.
- One French household cannot support population-level conclusions.

## Decisions

- [ADR-0001: Adopt PySpark for transformations](decisions/0001-adopt-pyspark-transformations.md)
- [ADR-0002: Use PostgreSQL and Parquet as system contracts](decisions/0002-postgresql-and-parquet-contracts.md)
