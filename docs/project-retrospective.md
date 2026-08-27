# Project retrospective

## Outcome against the objective

The objective was to build a local batch-processing system that could ingest more than one million timestamped observations, preserve trustworthy intermediate state, transform and aggregate the data at scale, and deliver a reproducible analytics package. The final system meets that objective. A clean run loaded and reconciled all 2,075,259 UCI household-energy readings, retained 25,979 incomplete but valid observations with explicit quality flags, produced 34,589 hourly and 1,442 daily feature rows, and passed all 13 automated acceptance checks.

The result is deliberately narrower than a production platform. It proves the complete data path and its contracts on one machine; it does not claim a cloud deployment, an automated schedule, a forecasting model, or tested distributed Spark fault tolerance.

## Major implementation steps

1. Assessed the source contract, licence, timestamp coverage, missingness, and single-household limitations.
2. Defined independent ingestion, PostgreSQL, Spark transformation, delivery, and verification responsibilities in Docker Compose.
3. Added deterministic batch identity, checksum and schema validation, transactional bulk loading, typed curation, quarantine, and hourly/daily aggregation.
4. Exported versioned Parquet datasets with a manifest, quality report, lineage identifiers, counts, and SHA-256 hashes.
5. Tested focused failure paths, ran the complete dataset from a clean database, reran ingestion to verify idempotency, and documented operations and recovery.

## What worked well

PostgreSQL `COPY` made full ingestion fast while keeping the load transactional. A source checksum tied the batch identity to the exact input and made reruns safe. Spark's partitioned JDBC read provided a genuine parallel transformation path without requiring a decorative cluster. Separating valid missing measurements from malformed records avoided silently discarding real source information. Finally, the manifest and verifier turned lineage, row counts, schemas, and output hashes into machine-checkable evidence rather than documentation-only claims.

Container boundaries also kept responsibilities understandable. The database remains internal, ingestion alone can reach the source network, consumer files do not require database credentials, and every operational job exits non-zero when its contract fails.

## Problems, causes, and responses

The original concept used plain Python for transformation. Although appropriate for the laptop-sized snapshot, it offered weak evidence of a scale-out path. Replacing that step with PySpark improved the architecture but introduced a much larger image, JVM startup cost, memory requirements, and JDBC configuration. Keeping Spark in local mode with configurable JDBC and shuffle partitions preserved reproducibility while stating the scalability limit honestly.

Source dates also use both one- and two-digit day/month forms, missing measurements are represented with question marks, and Parquet consumers need native timestamp/date types rather than display strings. These issues were addressed with explicit parsing, nullable numeric casts, quality flags, quarantine tests, and output-schema inspection. A continuous-integration import-path error further showed that container defaults can hide host-run assumptions; the workflow now sets the source path explicitly.

The main remaining technical limitations are the single-node database and Spark driver, a static historical snapshot rather than recurring arrivals, and the limited generalisability of one household. They are documented constraints, not silently broadened claims.

## Reliability, scalability, and maintainability

- **Reliability:** pinned input and driver checksums, transactions, deterministic IDs, health checks, quarantine, stage reconciliation, versioned outputs, and an idempotent rerun.
- **Scalability:** bulk loading, partitioned JDBC reads, parallel Spark transformations, configurable shuffle partitions, and compact aggregate marts. A worker cluster is a compatible future deployment, but it has not been tested here.
- **Maintainability:** small service modules, stable SQL and file contracts, pinned dependencies, automated tests, structured logs, architecture decisions, a runbook, and one-command orchestration.

## Security, governance, and data protection

Current controls include an internal database network, a non-administrator application role, ignored environment credentials, non-root job containers, read-only filesystems where practical, local-only source/output storage, source attribution, checksums, run lineage, and no identity enrichment. The dataset is still capable of revealing household routines, so access and retention remain relevant even though no names are included.

A production deployment should add secret-manager integration and rotation, encrypted volumes and backups, TLS between services, role separation for readers and writers, audit-log retention, vulnerability and image-signature checks, automated retention/deletion, restore drills, and documented incident response. These are proposed controls, not features claimed by the local implementation.

## Skills developed

The three most valuable technical skills were designing reproducible service and data contracts, implementing partitioned PySpark transformations over JDBC, and building lineage-based verification across database tables and Parquet files. The three most valuable soft skills were controlling scope, turning feedback into a proportionate architecture change, and communicating limitations with evidence instead of overstating the result.

For a future project, I would define acceptance checks and output schemas before implementation, test awkward source records in the first iteration, and capture clean-run evidence continuously rather than only at milestones. I would also time-box infrastructure experiments so that complexity must earn its place through a measured requirement.

## Strategy for a second real-time pipeline

A real-time path should be added beside the batch system, not inserted into it. Producers would publish timestamped readings to a partitioned event broker such as Kafka. Spark Structured Streaming would validate, watermark, quarantine, and aggregate events in bounded windows, using checkpointed state for restart recovery. The stream would write to separate real-time tables or topics and publish the same essential lineage and quality fields as the batch contract.

The existing batch pipeline would remain the authoritative backfill and reconciliation path. Stable event identifiers would support deduplication; a schema registry would control evolution; late data would be handled through an explicit watermark policy; and periodic reconciliation would compare streaming windows with recomputed batch results. The extension should first be tested for replay, duplicate events, late arrivals, checkpoint recovery, and consumer compatibility before any production-scale claim is made.
