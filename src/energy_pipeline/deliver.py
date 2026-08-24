from __future__ import annotations

import hashlib
import json
import logging
import os
import uuid
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from psycopg.types.json import Jsonb

from energy_pipeline.config import DatabaseSettings
from energy_pipeline.db import database_connection
from energy_pipeline.logging_utils import configure_logging, log_fields

LOGGER = logging.getLogger("energy_pipeline.deliver")


def sha256_file(path: Path, chunk_size: int = 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(chunk_size), b""):
            digest.update(chunk)
    return digest.hexdigest()


def json_value(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, Decimal):
        return float(value)
    return value


def arrow_value(value: Any) -> Any:
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, Decimal):
        return float(value)
    return value


def write_json_atomic(path: Path, payload: dict[str, Any]) -> None:
    temporary = path.with_suffix(path.suffix + ".part")
    with temporary.open("w", encoding="utf-8") as stream:
        json.dump(payload, stream, indent=2, sort_keys=True, default=json_value)
        stream.write("\n")
    os.replace(temporary, path)


def write_parquet_atomic(path: Path, table: pa.Table) -> None:
    temporary = path.with_suffix(path.suffix + ".part")
    pq.write_table(table, temporary, compression="zstd", version="2.6")
    os.replace(temporary, path)


def fetch_rows(connection, query: str, parameters: tuple[object, ...]) -> list[dict[str, Any]]:
    with connection.cursor() as cursor:
        cursor.execute(query, parameters)
        columns = [description.name for description in cursor.description or []]
        return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]


def rows_to_table(rows: list[dict[str, Any]]) -> pa.Table:
    if not rows:
        raise RuntimeError("Refusing to write an empty delivery table")
    normalized = [
        {column: arrow_value(value) for column, value in row.items()}
        for row in rows
    ]
    return pa.Table.from_pylist(normalized)


def run_delivery() -> None:
    settings = DatabaseSettings.from_environment()
    output_root = Path(os.getenv("OUTPUT_DIRECTORY", "/output"))
    schema_version = os.getenv("DELIVERY_SCHEMA_VERSION", "1.0.0")
    delivery_run_id = uuid.uuid4()

    with database_connection(settings) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT run_id, batch_id, version, details
                FROM metadata.processing_run
                WHERE stage = 'transform' AND status = 'complete'
                ORDER BY completed_at DESC
                LIMIT 1
                """
            )
            transform = cursor.fetchone()
            if transform is None:
                raise RuntimeError("No completed transformation run is available")
            transform_run_id, batch_id, transform_version, transform_details = transform
            cursor.execute(
                """
                INSERT INTO metadata.processing_run (
                    run_id, batch_id, parent_run_id, stage, version, status
                ) VALUES (%s, %s, %s, 'deliver', %s, 'running')
                """,
                (delivery_run_id, batch_id, transform_run_id, schema_version),
            )
        connection.commit()

    target = output_root / "deliveries" / str(transform_run_id)
    target.mkdir(parents=True, exist_ok=True)

    try:
        with database_connection(settings) as connection:
            hourly_rows = fetch_rows(
                connection,
                """
                SELECT transform_run_id::text, batch_id::text, event_hour,
                       estimated_energy_kwh, avg_active_power_kw,
                       max_active_power_kw, avg_voltage_v, avg_intensity_a,
                       records_total, records_complete
                FROM mart.hourly_energy
                WHERE transform_run_id = %s
                ORDER BY event_hour
                """,
                (transform_run_id,),
            )
            daily_rows = fetch_rows(
                connection,
                """
                SELECT transform_run_id::text, batch_id::text, event_date,
                       estimated_energy_kwh, avg_active_power_kw,
                       peak_active_power_kw, avg_voltage_v, avg_intensity_a,
                       records_total, records_complete
                FROM mart.daily_energy
                WHERE transform_run_id = %s
                ORDER BY event_date
                """,
                (transform_run_id,),
            )

            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT b.source_url, b.source_filename, b.source_checksum,
                           b.source_bytes, b.ingested_rows,
                           count(c.*) AS curated_rows,
                           count(c.*) FILTER (WHERE c.has_missing_measurement) AS missing_rows,
                           min(c.event_ts) AS minimum_event_ts,
                           max(c.event_ts) AS maximum_event_ts
                    FROM metadata.pipeline_batch b
                    JOIN curated.household_power c ON c.batch_id = b.batch_id
                    WHERE b.batch_id = %s AND c.transform_run_id = %s
                    GROUP BY b.source_url, b.source_filename, b.source_checksum,
                             b.source_bytes, b.ingested_rows
                    """,
                    (batch_id, transform_run_id),
                )
                quality_summary = cursor.fetchone()
                if quality_summary is None:
                    raise RuntimeError("Curated quality summary is unavailable")
                cursor.execute(
                    "SELECT count(*) FROM quality.quarantine WHERE transform_run_id = %s",
                    (transform_run_id,),
                )
                quarantine_rows = cursor.fetchone()[0]

        hourly_path = target / "hourly_energy_features.parquet"
        daily_path = target / "daily_energy_features.parquet"
        write_parquet_atomic(hourly_path, rows_to_table(hourly_rows))
        write_parquet_atomic(daily_path, rows_to_table(daily_rows))

        (
            source_url,
            source_filename,
            source_checksum,
            source_bytes,
            ingested_rows,
            curated_rows,
            missing_rows,
            minimum_event_ts,
            maximum_event_ts,
        ) = quality_summary

        quality_report = {
            "batch_id": str(batch_id),
            "transform_run_id": str(transform_run_id),
            "raw_rows": ingested_rows,
            "curated_rows": curated_rows,
            "quarantine_rows": quarantine_rows,
            "rows_with_missing_measurements": missing_rows,
            "minimum_event_ts": minimum_event_ts,
            "maximum_event_ts": maximum_event_ts,
            "row_reconciliation_passed": ingested_rows == curated_rows + quarantine_rows,
        }
        quality_path = target / "quality-report.json"
        write_json_atomic(quality_path, quality_report)

        files = {}
        for path in (hourly_path, daily_path, quality_path):
            files[path.name] = {
                "bytes": path.stat().st_size,
                "sha256": sha256_file(path),
            }

        manifest = {
            "schema_version": schema_version,
            "generated_at": datetime.now(timezone.utc),
            "delivery_run_id": str(delivery_run_id),
            "transform_run_id": str(transform_run_id),
            "transform_version": transform_version,
            "batch_id": str(batch_id),
            "source": {
                "url": source_url,
                "filename": source_filename,
                "sha256": source_checksum.strip(),
                "bytes": source_bytes,
                "citation": "Hebrail, G., & Berard, A. (2006). Individual Household Electric Power Consumption. UCI Machine Learning Repository. https://doi.org/10.24432/C58K54",
                "license": "CC BY 4.0",
            },
            "coverage": {
                "minimum_event_ts": minimum_event_ts,
                "maximum_event_ts": maximum_event_ts,
            },
            "row_counts": {
                "raw": ingested_rows,
                "curated": curated_rows,
                "quarantine": quarantine_rows,
                "hourly": len(hourly_rows),
                "daily": len(daily_rows),
            },
            "files": files,
            "transformation_evidence": transform_details,
        }
        manifest_path = target / "manifest.json"
        write_json_atomic(manifest_path, manifest)

        latest = output_root / "LATEST"
        latest.parent.mkdir(parents=True, exist_ok=True)
        latest_temporary = latest.with_suffix(".part")
        latest_temporary.write_text(f"{transform_run_id}\n", encoding="utf-8")
        os.replace(latest_temporary, latest)

        details = {
            "delivery_directory": f"deliveries/{transform_run_id}",
            "hourly_rows": len(hourly_rows),
            "daily_rows": len(daily_rows),
            "files": files,
        }
        with database_connection(settings) as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    UPDATE metadata.processing_run
                    SET status = 'complete', input_rows = %s, output_rows = %s,
                        details = %s, completed_at = now(), error_message = NULL
                    WHERE run_id = %s
                    """,
                    (
                        len(hourly_rows) + len(daily_rows),
                        len(hourly_rows) + len(daily_rows),
                        Jsonb(details),
                        delivery_run_id,
                    ),
                )
            connection.commit()

        LOGGER.info(
            "Delivery package complete",
            extra=log_fields(
                delivery_run_id=str(delivery_run_id),
                transform_run_id=str(transform_run_id),
                hourly_rows=len(hourly_rows),
                daily_rows=len(daily_rows),
                path=str(target),
            ),
        )
    except Exception as error:
        with database_connection(settings) as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    UPDATE metadata.processing_run
                    SET status = 'failed', completed_at = now(), error_message = %s
                    WHERE run_id = %s
                    """,
                    (str(error)[:4000], delivery_run_id),
                )
            connection.commit()
        raise


def main() -> None:
    configure_logging()
    run_delivery()


if __name__ == "__main__":
    main()
