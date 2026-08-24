from __future__ import annotations

import csv
import hashlib
import logging
import os
import shutil
import urllib.request
import uuid
import zipfile
from pathlib import Path

from energy_pipeline.config import DatabaseSettings, required_environment
from energy_pipeline.db import database_connection
from energy_pipeline.logging_utils import configure_logging, log_fields

LOGGER = logging.getLogger("energy_pipeline.ingest")

SOURCE_ARCHIVE_NAME = "individual-household-electric-power-consumption.zip"
SOURCE_MEMBER_NAME = "household_power_consumption.txt"
EXPECTED_HEADER = [
    "Date",
    "Time",
    "Global_active_power",
    "Global_reactive_power",
    "Voltage",
    "Global_intensity",
    "Sub_metering_1",
    "Sub_metering_2",
    "Sub_metering_3",
]


def sha256_file(path: Path, chunk_size: int = 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(chunk_size), b""):
            digest.update(chunk)
    return digest.hexdigest()


def batch_id_for_checksum(checksum: str) -> uuid.UUID:
    return uuid.uuid5(uuid.NAMESPACE_URL, f"uci-household-energy:{checksum}")


def download_source(url: str, destination: Path) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_suffix(destination.suffix + ".part")
    request = urllib.request.Request(
        url,
        headers={"User-Agent": "household-energy-spark-pipeline/1.0"},
    )
    LOGGER.info("Downloading source snapshot", extra=log_fields(url=url))
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            with temporary.open("wb") as output:
                shutil.copyfileobj(response, output, length=1024 * 1024)
        os.replace(temporary, destination)
    finally:
        temporary.unlink(missing_ok=True)


def extract_source(archive: Path, destination: Path) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_suffix(destination.suffix + ".part")
    try:
        with zipfile.ZipFile(archive) as package:
            members = package.namelist()
            if members != [SOURCE_MEMBER_NAME]:
                raise ValueError(f"Unexpected ZIP members: {members}")
            with package.open(SOURCE_MEMBER_NAME) as source, temporary.open("wb") as output:
                shutil.copyfileobj(source, output, length=1024 * 1024)
        os.replace(temporary, destination)
    finally:
        temporary.unlink(missing_ok=True)


def ensure_source(source_directory: Path, url: str, expected_checksum: str) -> tuple[Path, str]:
    archive = source_directory / SOURCE_ARCHIVE_NAME
    extracted = source_directory / SOURCE_MEMBER_NAME
    if not archive.exists():
        download_source(url, archive)
    checksum = sha256_file(archive)
    if checksum != expected_checksum:
        raise ValueError(
            "Source SHA-256 mismatch: "
            f"expected {expected_checksum}, observed {checksum}"
        )
    if not extracted.exists():
        LOGGER.info("Extracting verified source snapshot")
        extract_source(archive, extracted)
    return extracted, checksum


def mark_failed(settings: DatabaseSettings, batch_id: uuid.UUID, error: Exception) -> None:
    message = str(error)[:4000]
    try:
        with database_connection(settings) as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    UPDATE metadata.pipeline_batch
                    SET status = 'failed', completed_at = clock_timestamp(), error_message = %s
                    WHERE batch_id = %s
                    """,
                    (message, batch_id),
                )
            connection.commit()
    except Exception:
        LOGGER.exception("Unable to record failed ingestion status")


def ingest_source() -> None:
    settings = DatabaseSettings.from_environment()
    source_url = required_environment("DATASET_URL")
    expected_checksum = required_environment("DATASET_SHA256").lower()
    expected_rows = int(os.getenv("EXPECTED_SOURCE_ROWS", "2075259"))
    source_directory = Path(os.getenv("SOURCE_DIRECTORY", "/data/source"))

    source_path, checksum = ensure_source(source_directory, source_url, expected_checksum)
    archive_path = source_directory / SOURCE_ARCHIVE_NAME
    batch_id = batch_id_for_checksum(checksum)

    with database_connection(settings) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT status, ingested_rows
                FROM metadata.pipeline_batch
                WHERE batch_id = %s
                """,
                (batch_id,),
            )
            existing = cursor.fetchone()
            if existing and existing[0] == "complete" and existing[1] == expected_rows:
                LOGGER.info(
                    "Completed source snapshot already present; ingestion skipped",
                    extra=log_fields(batch_id=str(batch_id), rows=existing[1]),
                )
                return

            cursor.execute(
                """
                INSERT INTO metadata.pipeline_batch (
                    batch_id, source_url, source_filename, source_checksum,
                    source_bytes, expected_rows, status, started_at,
                    completed_at, error_message
                )
                VALUES (%s, %s, %s, %s, %s, %s, 'loading', now(), NULL, NULL)
                ON CONFLICT (batch_id) DO UPDATE SET
                    status = 'loading', started_at = now(), completed_at = NULL,
                    error_message = NULL
                """,
                (
                    batch_id,
                    source_url,
                    SOURCE_MEMBER_NAME,
                    checksum,
                    archive_path.stat().st_size,
                    expected_rows,
                ),
            )
        connection.commit()

    try:
        with database_connection(settings) as connection:
            with connection.cursor() as cursor:
                cursor.execute("DELETE FROM raw.household_power WHERE batch_id = %s", (batch_id,))
                with source_path.open("r", encoding="utf-8", newline="") as stream:
                    reader = csv.reader(stream, delimiter=";")
                    header = next(reader, None)
                    if header != EXPECTED_HEADER:
                        raise ValueError(f"Unexpected source header: {header}")

                    copy_sql = """
                        COPY raw.household_power (
                            batch_id, source_row, date_text, time_text,
                            global_active_power_text, global_reactive_power_text,
                            voltage_text, global_intensity_text,
                            sub_metering_1_text, sub_metering_2_text,
                            sub_metering_3_text
                        ) FROM STDIN
                    """
                    row_count = 0
                    with cursor.copy(copy_sql) as copy:
                        for row_count, row in enumerate(reader, start=1):
                            if len(row) != len(EXPECTED_HEADER):
                                raise ValueError(
                                    f"Source row {row_count} has {len(row)} fields; expected 9"
                                )
                            copy.write_row((batch_id, row_count, *row))
                            if row_count % 250_000 == 0:
                                LOGGER.info(
                                    "Bulk ingestion progress",
                                    extra=log_fields(rows=row_count),
                                )

                if row_count != expected_rows:
                    raise ValueError(
                        f"Source row count mismatch: expected {expected_rows}, observed {row_count}"
                    )

                cursor.execute(
                    """
                    UPDATE metadata.pipeline_batch
                    SET status = 'complete', ingested_rows = %s,
                        completed_at = clock_timestamp(), error_message = NULL
                    WHERE batch_id = %s
                    """,
                    (row_count, batch_id),
                )
            connection.commit()
    except Exception as error:
        mark_failed(settings, batch_id, error)
        raise

    LOGGER.info(
        "Source ingestion complete",
        extra=log_fields(
            batch_id=str(batch_id),
            rows=expected_rows,
            source_checksum=checksum,
        ),
    )


def main() -> None:
    configure_logging()
    ingest_source()


if __name__ == "__main__":
    main()
