# ADR-0002: Use PostgreSQL and Parquet as system contracts

**Status:** Accepted
**Date:** 2026-08-24
**Deciders:** Navid Broumandfar

## Context

The pipeline needs durable state between independent jobs, transparent quality evidence, and a portable delivery format for a future machine-learning consumer. It runs locally and must be reproducible through Docker.

## Decision

Use PostgreSQL as the durable service boundary for raw, curated, quarantine, aggregate, and run metadata. Deliver hourly and daily feature tables as compressed Parquet with a JSON manifest and quality report.

## Options considered

| Option | Complexity | Transactional evidence | Analytics portability | Decision |
|---|---:|---:|---:|---|
| PostgreSQL only | Low | Strong | Medium | Rejected for delivery |
| Files/object storage only | Medium | Weak for batch control | Strong | Rejected for system state |
| PostgreSQL plus Parquet | Medium | Strong | Strong | Accepted |

## Trade-off analysis

Maintaining both database tables and output files adds one delivery step, but it separates operational state from the consumer contract. PostgreSQL provides constraints, transactions, and queryable lineage; Parquet provides compact, typed, read-only analytics delivery.

## Consequences

- Consumers do not need database credentials.
- Delivery files require checksums and reconciliation with database counts.
- PostgreSQL remains a single-node storage service and is not presented as unlimited-scale storage.
- A future object store can receive the same versioned delivery directory without changing transformations.

## Action items

- [x] Define raw, curated, quarantine, mart, and processing-run schemas.
- [x] Define the Parquet, manifest, and quality-report contract.
- [ ] Validate the contract with the complete dataset.
