# ADR-0001: Adopt PySpark for batch transformations

**Status:** Accepted
**Date:** 2026-08-24
**Deciders:** Navid Broumandfar

## Context

The initial conception used Python for ingestion, transformation, and delivery because the 2.1-million-row dataset fits on one laptop. Phase 1 review agreed that the Docker/PostgreSQL backbone was sound but requested a big-data technology such as Spark for transformations. The system must remain local, reproducible, understandable, and small enough to verify completely.

## Decision

Use a dedicated Dockerized PySpark job for preprocessing and aggregation. It reads PostgreSQL raw records through configurable JDBC partitions, writes typed and quarantined records back to PostgreSQL, and calculates hourly and daily marts. Ingestion and delivery remain lightweight Python jobs.

## Options considered

### Option A: Plain Python transformation

| Dimension | Assessment |
|---|---|
| Complexity | Low |
| Laptop cost | Low |
| Scale-out path | Limited |
| Review alignment | Weak |

**Pros:** Small image, quick startup, easy debugging.
**Cons:** Does not demonstrate a big-data processing engine and provides weaker scalability evidence.

### Option B: PySpark transformation

| Dimension | Assessment |
|---|---|
| Complexity | Medium |
| Laptop cost | Medium |
| Scale-out path | Strong |
| Review alignment | Strong |

**Pros:** Partitioned processing, familiar DataFrame API, clear path from local mode to a worker cluster, and direct alignment with review feedback.
**Cons:** Larger image, higher memory use, slower startup, and more moving parts.

### Option C: Spark cluster plus object storage

| Dimension | Assessment |
|---|---|
| Complexity | High |
| Laptop cost | High |
| Scale-out path | Strongest |
| Review alignment | Strong but excessive |

**Pros:** More production-like distributed deployment.
**Cons:** Adds workers, object storage, credentials, networking, and failure modes without a course requirement or measured need.

## Trade-off analysis

Option B is the smallest change that materially strengthens scalability evidence and answers the review. Running Spark in local mode avoids decorative cluster infrastructure while preserving the same JDBC and output contracts that a cluster could use later.

## Consequences

- Transformation logic is isolated from ingestion and delivery.
- The project requires more container memory and a larger image download.
- JDBC partitioning and Spark task counts become measurable evidence.
- A future multi-worker deployment can reuse the transformation code.
- Claims remain limited to local-mode execution until a cluster is actually tested.

## Action items

- [x] Add the pinned Spark image and PostgreSQL JDBC driver.
- [x] Define transformation, quarantine, and aggregate contracts.
- [x] Execute and verify the complete dataset.
