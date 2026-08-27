# Verification evidence

## Reference environment

- Execution date: 2026-08-27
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
| Ingestion duration | 15.47 seconds |
| Spark transformation duration | 47.19 seconds |
| Delivery duration | 3.02 seconds |

Zero quarantined rows is a measured result, not evidence that validation was bypassed. The Spark job checks timestamps, ranges, and numeric casts; its focused test supplies an invalid row and confirms that the row enters quarantine. Missing source measurements are valid observations and remain in the curated table with an explicit quality flag.

## Delivery contract

The reference delivery uses batch ID `29fd8b02-b1de-5a34-ac22-e693bd6d7d8d`, transform run ID `c8468487-6a8d-4273-bcb0-632b5c8fd6fe`, and delivery run ID `ca951152-3181-4045-943c-ad0cf2bccfd1`. It contains:

| File | Rows | Bytes | SHA-256 |
|---|---:|---:|---|
| `hourly_energy_features.parquet` | 34,589 | 1,275,613 | `8bcd11def3d83e485fefd47a0eddab258ed7c004fc227a2eaffc12601e1d4478` |
| `daily_energy_features.parquet` | 1,442 | 64,014 | `737bfa9b05d860649cc9005a351d494014a8e53be8e068e797052fc07f33ade1` |
| `quality-report.json` | n/a | 363 | `79c92cec4d0f7ea481f55adc784db28289ef788cac3603423601760720da42f0` |

Parquet inspection confirmed that `event_hour` is a timestamp and `event_date` is a date, rather than a formatted string.

## Automated acceptance checks

The verifier passed all 13 checks: expected source contract, ingestion count, raw count, stage reconciliation, transformation metadata, missingness preservation, delivery lineage, manifest lineage, manifest counts, hourly output presence, daily output presence, delivery metadata, and output checksums.

After the clean run, ingestion was executed once more against the unchanged checksum. It detected the completed deterministic batch, skipped reloading, returned the same batch ID, and retained the 2,075,259-row count. This verifies the documented idempotent rerun behavior.

## Scope of the evidence

This reference run demonstrates reproducibility and partitioned Spark processing on the stated local environment. It does not claim that a multi-worker Spark cluster, cloud deployment, streaming path, or automatic scheduler was tested.
