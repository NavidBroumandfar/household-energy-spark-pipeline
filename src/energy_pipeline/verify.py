from __future__ import annotations

import json
import os
import sys
from pathlib import Path

from energy_pipeline.config import DatabaseSettings
from energy_pipeline.db import database_connection
from energy_pipeline.deliver import sha256_file


def verify_pipeline() -> dict[str, object]:
    settings = DatabaseSettings.from_environment()
    output_root = Path(os.getenv("OUTPUT_DIRECTORY", "/output"))
    expected_source_rows = int(os.getenv("EXPECTED_SOURCE_ROWS", "2075259"))

    with database_connection(settings) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT run_id, batch_id, details
                FROM metadata.processing_run
                WHERE stage = 'transform' AND status = 'complete'
                ORDER BY completed_at DESC
                LIMIT 1
                """
            )
            transform = cursor.fetchone()
            if transform is None:
                raise RuntimeError("No completed transformation run")
            transform_run_id, batch_id, transform_details = transform

            cursor.execute(
                """
                SELECT run_id, parent_run_id, details
                FROM metadata.processing_run
                WHERE stage = 'deliver' AND status = 'complete'
                  AND parent_run_id = %s
                ORDER BY completed_at DESC
                LIMIT 1
                """,
                (transform_run_id,),
            )
            delivery = cursor.fetchone()
            if delivery is None:
                raise RuntimeError("No completed delivery for the latest transformation")
            delivery_run_id, parent_run_id, delivery_details = delivery

            cursor.execute(
                """
                SELECT expected_rows, ingested_rows
                FROM metadata.pipeline_batch
                WHERE batch_id = %s AND status = 'complete'
                """,
                (batch_id,),
            )
            expected_rows, ingested_rows = cursor.fetchone()

            cursor.execute("SELECT count(*) FROM raw.household_power WHERE batch_id = %s", (batch_id,))
            raw_rows = cursor.fetchone()[0]
            cursor.execute(
                "SELECT count(*) FROM curated.household_power WHERE transform_run_id = %s",
                (transform_run_id,),
            )
            curated_rows = cursor.fetchone()[0]
            cursor.execute(
                "SELECT count(*) FROM quality.quarantine WHERE transform_run_id = %s",
                (transform_run_id,),
            )
            quarantine_rows = cursor.fetchone()[0]
            cursor.execute(
                "SELECT count(*) FROM mart.hourly_energy WHERE transform_run_id = %s",
                (transform_run_id,),
            )
            hourly_rows = cursor.fetchone()[0]
            cursor.execute(
                "SELECT count(*) FROM mart.daily_energy WHERE transform_run_id = %s",
                (transform_run_id,),
            )
            daily_rows = cursor.fetchone()[0]
            cursor.execute(
                """
                SELECT count(*)
                FROM curated.household_power
                WHERE transform_run_id = %s AND has_missing_measurement
                """,
                (transform_run_id,),
            )
            missing_rows = cursor.fetchone()[0]

    target = output_root / "deliveries" / str(transform_run_id)
    manifest_path = target / "manifest.json"
    if not manifest_path.is_file():
        raise RuntimeError(f"Delivery manifest is missing: {manifest_path}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

    file_checks: dict[str, bool] = {}
    for filename, metadata in manifest.get("files", {}).items():
        path = target / filename
        file_checks[filename] = (
            path.is_file()
            and path.stat().st_size == metadata["bytes"]
            and sha256_file(path) == metadata["sha256"]
        )

    checks = {
        "expected_source_contract": expected_rows == expected_source_rows,
        "ingestion_count": ingested_rows == expected_source_rows,
        "raw_count": raw_rows == ingested_rows,
        "stage_reconciliation": curated_rows + quarantine_rows == raw_rows,
        "transform_metadata": transform_details.get("curated_rows") == curated_rows,
        "hourly_output_present": hourly_rows > 0,
        "daily_output_present": daily_rows > 0,
        "missingness_preserved": missing_rows > 0,
        "delivery_parent": parent_run_id == transform_run_id,
        "delivery_metadata": (
            delivery_details.get("hourly_rows") == hourly_rows
            and delivery_details.get("daily_rows") == daily_rows
        ),
        "manifest_run": manifest.get("transform_run_id") == str(transform_run_id),
        "manifest_counts": manifest.get("row_counts")
        == {
            "raw": raw_rows,
            "curated": curated_rows,
            "quarantine": quarantine_rows,
            "hourly": hourly_rows,
            "daily": daily_rows,
        },
        "output_checksums": bool(file_checks) and all(file_checks.values()),
    }

    return {
        "status": "pass" if all(checks.values()) else "fail",
        "batch_id": str(batch_id),
        "transform_run_id": str(transform_run_id),
        "delivery_run_id": str(delivery_run_id),
        "checks": checks,
        "files": file_checks,
        "metrics": {
            "raw_rows": raw_rows,
            "curated_rows": curated_rows,
            "quarantine_rows": quarantine_rows,
            "rows_with_missing_measurements": missing_rows,
            "hourly_rows": hourly_rows,
            "daily_rows": daily_rows,
        },
    }


def main() -> None:
    try:
        result = verify_pipeline()
    except Exception as error:
        print(json.dumps({"status": "error", "error": str(error)}, indent=2))
        sys.exit(1)
    print(json.dumps(result, indent=2, sort_keys=True))
    if result["status"] != "pass":
        sys.exit(1)


if __name__ == "__main__":
    main()
