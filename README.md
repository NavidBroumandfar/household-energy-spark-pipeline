<p align="center">
  <img src="docs/assets/pipeline-banner.svg" alt="Household Energy Spark Pipeline — verified batch processing from source data to Parquet" width="100%">
</p>

<h1 align="center">Household Energy Spark Pipeline</h1>

<p align="center">
  A reproducible, production-minded batch pipeline that turns 2.1 million household electricity readings into validated hourly and daily analytics datasets.
</p>

<p align="center">
  <a href="https://github.com/NavidBroumandfar/household-energy-spark-pipeline/actions/workflows/ci.yml"><img src="https://github.com/NavidBroumandfar/household-energy-spark-pipeline/actions/workflows/ci.yml/badge.svg" alt="CI status"></a>
  <img src="https://img.shields.io/badge/Apache_Spark-4.1.2-E25A1C?logo=apachespark&logoColor=white" alt="Apache Spark 4.1.2">
  <img src="https://img.shields.io/badge/PostgreSQL-16.15-4169E1?logo=postgresql&logoColor=white" alt="PostgreSQL 16.15">
  <img src="https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white" alt="Python 3.12">
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-2ea44f" alt="MIT License"></a>
</p>

## At a glance

| Source contract | Transformation | Delivery contract | Verification |
|---|---|---|---|
| 2,075,259 timestamped readings | PySpark with partitioned JDBC | Versioned Zstandard Parquet | 13 reconciliation checks |
| SHA-256 and schema validation | Typed curation and quarantine | Manifest and quality report | Idempotent ingestion |
| PostgreSQL transactional load | Hourly and daily aggregation | File-level SHA-256 checksums | Recorded lineage and row counts |

The implementation is intentionally local and inspectable. It demonstrates reliable batch engineering without hiding complexity behind cloud services or adding infrastructure the workload does not need.

## Architecture

```mermaid
flowchart LR
    SOURCE[UCI source snapshot<br/>2,075,259 rows]

    subgraph COMPOSE[Docker Compose]
        INGEST[Python ingestion<br/>verify · extract · COPY]
        DB[(PostgreSQL<br/>raw · curated · quality · marts)]
        SPARK[PySpark transformation<br/>type · validate · aggregate]
        DELIVER[Delivery service<br/>Parquet · manifest · checksums]
        VERIFY[Verifier<br/>lineage · counts · hashes]
    end

    OUTPUT[Versioned analytics package<br/>hourly + daily features]

    SOURCE --> INGEST --> DB
    DB -->|4 JDBC partitions| SPARK --> DB
    DB --> DELIVER --> OUTPUT
    DB --> VERIFY
    OUTPUT --> VERIFY

    classDef source fill:#0f766e,color:#fff,stroke:#14b8a6;
    classDef service fill:#172554,color:#fff,stroke:#60a5fa;
    classDef store fill:#312e81,color:#fff,stroke:#a5b4fc;
    classDef output fill:#713f12,color:#fff,stroke:#fbbf24;
    class SOURCE source;
    class INGEST,SPARK,DELIVER,VERIFY service;
    class DB store;
    class OUTPUT output;
```

PostgreSQL is isolated on an internal Docker network. Only ingestion has outbound access, and only when the checksum-pinned source is not already cached. See the full [architecture](docs/architecture.md) and recorded [design decisions](docs/decisions/).

## Why this design

- **Reliable:** transactional bulk loading, deterministic batch IDs, invalid-record quarantine, health checks, and explicit stage reconciliation.
- **Scalable within stated bounds:** PostgreSQL `COPY`, configurable JDBC partitions, parallel Spark transformations, and compact downstream marts.
- **Maintainable:** independent containers, pinned dependencies, stable schemas, structured logs, tests, and one-command orchestration.
- **Traceable:** dataset attribution, source and output checksums, run metadata, schema versions, row counts, and coverage dates.
- **Security-aware:** internal database networking, non-root jobs, least-privilege credentials, read-only filesystems, and ignored local data and secrets.

## Quick start

### Requirements

- Docker Engine with Docker Compose
- At least 4 CPU cores and 6 GB memory available to containers
- Internet access for the first image build and source retrieval

No host Python, Java, Spark, or PostgreSQL installation is required.

```bash
git clone https://github.com/NavidBroumandfar/household-energy-spark-pipeline.git
cd household-energy-spark-pipeline
cp .env.example .env
make test
make pipeline
```

`make pipeline` builds the images, starts PostgreSQL, ingests the complete source, runs Spark transformations, exports the delivery package, and verifies every stage.

## Verified reference run

| Metric | Result |
|---|---:|
| Source rows ingested | 2,075,259 |
| Curated measurement rows | 2,075,259 |
| Rows retaining missing measurements | 25,979 |
| Quarantined malformed rows | 0 |
| Hourly feature rows | 34,589 |
| Daily feature rows | 1,442 |
| Timestamp coverage | 2006-12-16 17:24 to 2010-11-26 21:02 |

All 13 automated acceptance checks passed in the recorded clean run. Zero quarantined source rows is a measured result, not a bypass: the Spark test supplies an invalid record and confirms that quarantine behavior works. Full timings, output schemas, hashes, and environment details are in [verification evidence](docs/verification.md).

## Delivery package

Each successful transformation produces an immutable directory under `output/deliveries/<transform-run-id>/`:

```text
hourly_energy_features.parquet
daily_energy_features.parquet
manifest.json
quality-report.json
```

The manifest connects each file to its source checksum, batch ID, transformation version, row counts, coverage window, and SHA-256 digest.

## Repository map

| Path | Purpose |
|---|---|
| [`src/energy_pipeline/`](src/energy_pipeline/) | Ingestion, Spark transformation, delivery, and verification code |
| [`sql/init/`](sql/init/) | Database roles, schemas, tables, indexes, and grants |
| [`docker/`](docker/) | Pinned Python and Spark container definitions |
| [`tests/`](tests/) | Focused Python and Spark transformation tests |
| [`docs/architecture.md`](docs/architecture.md) | Boundaries, data flow, quality attributes, and trade-offs |
| [`docs/runbook.md`](docs/runbook.md) | Operation, recovery, reset, backup, and troubleshooting |
| [`docs/verification.md`](docs/verification.md) | Measured full-dataset evidence and delivery checksums |
| [`docs/project-retrospective.md`](docs/project-retrospective.md) | Final technical reflection, lessons learned, and real-time extension strategy |
| [`docs/decisions/`](docs/decisions/) | Architecture decision records |

## Useful commands

```bash
make test       # Run Python and Spark tests in containers
make pipeline   # Build and run the complete verified batch
make status     # Show service state and current verification result
make verify     # Re-run database and file reconciliation
make logs       # Inspect recent container logs
make down       # Stop services while preserving data
make reset      # Delete the database volume and generated deliveries
```

For stage-by-stage execution and recovery procedures, use the [runbook](docs/runbook.md).

## Continuous integration

GitHub Actions runs fast, deterministic checks on every push and pull request: Python unit tests, bytecode compilation, dependency validation, and Docker Compose configuration validation. The complete 2.1-million-row Spark run remains an explicit local acceptance test because it is resource-intensive and produces versioned delivery evidence.

## Deliberate scope

This repository prepares analytics-ready data. It does not claim to include a forecasting model, dashboard, cloud deployment, scheduler, streaming system, or tested multi-worker Spark cluster. Those are potential extensions only after measured requirements justify them; see the [roadmap](ROADMAP.md) and [project retrospective](docs/project-retrospective.md).

## Dataset and attribution

Hebrail, G., & Berard, A. (2006). *Individual Household Electric Power Consumption* [Dataset]. UCI Machine Learning Repository. <https://doi.org/10.24432/C58K54>

The CC BY 4.0 dataset is downloaded at runtime, attributed, checksum-verified, and excluded from Git. See the [dataset assessment](docs/dataset-assessment.md) for suitability and limitations.

## License

Project code is available under the [MIT License](LICENSE). The source dataset remains governed by its own CC BY 4.0 licence and is not redistributed here.
