# Roadmap

## Milestone 1 - Conception

Status: complete

- Select a licensed timestamped dataset with more than one million observations.
- Define ingestion, storage, transformation, aggregation, and delivery boundaries.
- Identify reliability, scalability, maintainability, security, governance, and protection controls.

## Milestone 2 - Reproducible batch backbone

Status: complete

- Build isolated Docker services for PostgreSQL, ingestion, PySpark transformation, and delivery.
- Load and reconcile the complete 2,075,259-row source snapshot.
- Produce curated measurements, quarantine evidence, and hourly/daily aggregates.
- Export versioned Parquet files, a manifest, and a quality report.
- Verify tests, idempotent reruns, and clean-machine instructions.

Measured evidence from the clean reference run is recorded in [docs/verification.md](docs/verification.md).

## Milestone 3 - Final hardening

Status: complete

- Incorporate implementation feedback.
- Repeat the pipeline from a clean environment and record final evidence.
- Improve documentation, operational recovery, and known limitations.
- Complete the technical and personal project reflection.
- Tag `v1.0.0` and publish the first GitHub release after final feedback and a clean verification run.

The clean finalization run and its checksums are recorded in [docs/verification.md](docs/verification.md). The final technical and personal lessons are recorded in [docs/project-retrospective.md](docs/project-retrospective.md).

## Portfolio extensions

Status: explicitly outside the current implementation

- Schedule recurring batches with a lightweight orchestrator.
- Run Spark on multiple workers when measured scale justifies it.
- Add a separate real-time ingestion path without changing the batch contracts.
- Connect the versioned feature output to a forecasting experiment.
