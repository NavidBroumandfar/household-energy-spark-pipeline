# Household Energy Spark Pipeline

A reproducible, local batch data pipeline that converts 2.1 million one-minute household electricity readings into quality-checked hourly and daily feature datasets.

The project uses Docker Compose, PostgreSQL, Python, and Apache Spark. It demonstrates source verification, idempotent bulk ingestion, partitioned JDBC transformation, invalid-record quarantine, aggregate reconciliation, and versioned Parquet delivery.

## Architecture

```mermaid
flowchart LR
    UCI[UCI source snapshot] -->|checksum + schema verification| ING[Python ingest job]
    ING -->|transactional COPY| RAW[(PostgreSQL raw tables)]
    RAW -->|partitioned JDBC read| SPARK[PySpark transform job]
    SPARK --> CUR[(Curated measurements)]
    SPARK --> QUAR[(Quarantine + quality metadata)]
    SPARK --> MART[(Hourly + daily aggregates)]
    MART --> DEL[Python delivery job]
    DEL --> OUT[Versioned Parquet + manifest + quality report]
```

The database is isolated on an internal Docker network. Only the ingestion job has outbound access to retrieve the public source when it is not already cached locally.

See [Architecture](docs/architecture.md), [Roadmap](ROADMAP.md), [Runbook](docs/runbook.md), and [Verification evidence](docs/verification.md) for the design, operating procedure, and measured results.

## Quick start

Requirements: Docker Engine with Compose, at least 4 CPU cores, and 6 GB of memory available to containers.

```bash
cp .env.example .env
make test
make pipeline
```

`make pipeline` builds the images, starts PostgreSQL, ingests the complete UCI source, runs PySpark transformations, exports the delivery package, and verifies the result.

Generated files are written beneath `output/deliveries/<transform-run-id>/` and are intentionally excluded from Git.

## Verified reference run

A clean local run processed all 2,075,259 source rows with Spark 4.1.2. It produced 2,075,259 curated measurements, 34,589 hourly rows, and 1,442 daily rows. No malformed records were quarantined; 25,979 records with one or more missing measurements were retained and reported. All automated reconciliation checks passed. See [Verification evidence](docs/verification.md) for the environment, commands, timings, schemas, and checksums.

## Useful commands

```bash
make status       # Show service and pipeline status
make verify       # Re-run database and file reconciliation checks
make logs         # Inspect recent service logs
make down         # Stop containers without deleting data
make reset        # Delete the local database volume and generated outputs
```

## Data source

Hebrail, G., & Berard, A. (2006). *Individual Household Electric Power Consumption* [Dataset]. UCI Machine Learning Repository. <https://doi.org/10.24432/C58K54>

The dataset is licensed under CC BY 4.0. Raw data is downloaded at runtime, attributed, and excluded from this repository. See [Dataset assessment](docs/dataset-assessment.md).

## Scope

The repository delivers prepared data, not a forecasting model, dashboard, cloud deployment, or streaming system. Future extensions are clearly separated in the roadmap.

## License

Project code is released under the [MIT License](LICENSE). The UCI dataset remains governed by its CC BY 4.0 licence and is not redistributed here.
