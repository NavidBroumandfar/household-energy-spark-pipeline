# Runbook

## Prerequisites

- Docker Engine and Docker Compose.
- At least 4 CPU cores and 6 GB memory available to containers.
- Internet access for the first image build and dataset retrieval.

No host Python or Java installation is required.

## First run

```bash
cp .env.example .env
make test
make pipeline
```

The source ZIP is cached under `data/source/`. PostgreSQL data is stored in a named Docker volume. Delivery artifacts are written under `output/deliveries/`.

## Stage-by-stage execution

```bash
make build
make up
make ingest
make transform
make deliver
make verify
```

Each command exits non-zero on failure. Re-running `make ingest` with the same completed source checksum skips the bulk load and reports the existing deterministic batch ID.

## Inspect status

```bash
make status
make logs
```

For a database summary without exposing PostgreSQL to the host:

```bash
docker compose run --rm verify
```

## Stop and resume

```bash
make down
make up
```

Stopping containers preserves the named PostgreSQL volume and local data/output directories.

## Full reset

`make reset` deletes the project database volume and generated delivery files. The cached source ZIP is retained so the next run can reproduce the same snapshot without downloading it again.

```bash
make reset
make pipeline
```

## Backup and restore

Create a local compressed database backup:

```bash
docker compose exec -T db pg_dump -U postgres -d energy -Fc > output/energy.backup
```

Restore after a reset and database startup:

```bash
docker compose exec -T db pg_restore -U postgres -d energy --clean --if-exists < output/energy.backup
```

Backups contain the source-derived household measurements and must remain local.

## Common failures

| Symptom | Likely cause | Response |
|---|---|---|
| Database is unhealthy | Credentials changed after the volume was initialized | Run `make reset`, then retry with the current `.env` |
| Source checksum mismatch | Source snapshot changed or local file is corrupt | Remove only the cached ZIP, then rerun ingestion; investigate before updating the pinned checksum |
| Spark exits with memory errors | Docker has insufficient memory | Allocate at least 6 GB and rerun `make transform` |
| Verification reports missing files | Delivery did not complete after transformation | Run `make deliver`, then `make verify` |
| Raw count differs from 2,075,259 | Incomplete or changed source | Treat as a failed run; do not bypass the expected-count check |
