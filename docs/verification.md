# Verification evidence

## Reference environment

- Execution date: 2026-08-24
- Host: macOS on Apple Silicon
- Local container runtime: Colima with 4 CPUs and 8 GiB memory
- Docker Engine: 29.5.2
- Docker Compose: 5.2.0
- Apache Spark: 4.1.2, local mode with two worker threads
- PostgreSQL: 16.15
- JDBC and Spark shuffle partitions: 4 each

## Clean-run procedure

The reference result was produced from an empty project database and an empty delivery directory:

```bash
make reset
make test
make pipeline
```

The Python test service passed four unit tests. The Spark test service passed its transformation test, including single-digit source dates, missing-value preservation, invalid-row quarantine, and aggregate construction.

## Measured results

| Evidence | Result |
|---|---:|
| Source rows ingested | 2,075,259 |
| Curated measurement rows | 2,075,259 |
| Quarantined rows | 0 |
| Rows retaining one or more missing measurements | 25,979 |
| Hourly aggregate rows | 34,589 |
| Daily aggregate rows | 1,442 |
| Timestamp coverage | 2006-12-16 17:24 to 2010-11-26 21:02 |
| Ingestion duration | 12.45 seconds |
| Spark transformation duration | 43.89 seconds |
| Delivery duration | 3.06 seconds |

Zero quarantined rows is a measured result, not evidence that validation was bypassed. The Spark job checks timestamps, ranges, and numeric casts; its focused test supplies an invalid row and confirms that the row enters quarantine. Missing source measurements are valid observations and remain in the curated table with an explicit quality flag.

## Delivery contract

The reference delivery uses transform run ID `9aef02c7-144e-40e5-841d-c2f731d2f8af` and contains:

| File | Rows | Bytes | SHA-256 |
|---|---:|---:|---|
| `hourly_energy_features.parquet` | 34,589 | 1,275,613 | `e158677081cfb4e80b2b9b54c8bbc514a3f2b15aff536e08154e00ed7a7fae2a` |
| `daily_energy_features.parquet` | 1,442 | 64,014 | `14b624c860110141fdac79e52b4b13d3751c7041e622ce0d51b60bb556c23551` |
| `quality-report.json` | n/a | 363 | `b1c65e4cc05f9f9d016790bb122bd69f7021cfbd1c14e9a3267b9394c7187ac7` |

Parquet inspection confirmed that `event_hour` is a timestamp and `event_date` is a date, rather than a formatted string.

## Automated acceptance checks

The verifier passed all 13 checks: expected source contract, ingestion count, raw count, stage reconciliation, transformation metadata, missingness preservation, delivery lineage, manifest lineage, manifest counts, hourly output presence, daily output presence, delivery metadata, and output checksums.

## Scope of the evidence

This reference run demonstrates reproducibility and partitioned Spark processing on the stated local environment. It does not claim that a multi-worker Spark cluster, cloud deployment, streaming path, or automatic scheduler was tested.
