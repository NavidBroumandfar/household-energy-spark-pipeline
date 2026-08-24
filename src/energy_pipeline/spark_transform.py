from __future__ import annotations

import json
import logging
import os
import sys
import uuid
from functools import reduce

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from energy_pipeline.logging_utils import configure_logging, log_fields

LOGGER = logging.getLogger("energy_pipeline.transform")

RAW_NUMERIC_COLUMNS = {
    "global_active_power_text": "global_active_power_kw",
    "global_reactive_power_text": "global_reactive_power_kw",
    "voltage_text": "voltage_v",
    "global_intensity_text": "global_intensity_a",
    "sub_metering_1_text": "sub_metering_1_wh",
    "sub_metering_2_text": "sub_metering_2_wh",
    "sub_metering_3_text": "sub_metering_3_wh",
}


def parsed_number(column_name: str):
    escaped = column_name.replace("`", "``")
    return F.expr(
        f"try_cast(nullif(nullif(trim(`{escaped}`), '?'), '') as double)"
    )


def source_value_present(column_name: str):
    return ~F.trim(F.coalesce(F.col(column_name), F.lit(""))).isin("", "?")


def build_curated_frames(
    raw_frame: DataFrame,
    transform_run_id: str,
) -> tuple[DataFrame, DataFrame]:
    typed = raw_frame.withColumn(
        "event_ts",
        F.try_to_timestamp(
            F.concat_ws(" ", F.col("date_text"), F.col("time_text")),
            F.lit("d/M/yyyy HH:mm:ss"),
        ),
    )
    for raw_name, typed_name in RAW_NUMERIC_COLUMNS.items():
        typed = typed.withColumn(typed_name, parsed_number(raw_name))

    malformed_conditions = [
        source_value_present(raw_name) & F.col(typed_name).isNull()
        for raw_name, typed_name in RAW_NUMERIC_COLUMNS.items()
    ]
    malformed_numeric = reduce(lambda left, right: left | right, malformed_conditions)

    negative_conditions = [
        F.col(name).isNotNull() & (F.col(name) < F.lit(0.0))
        for name in RAW_NUMERIC_COLUMNS.values()
        if name != "voltage_v"
    ]
    negative_measurement = reduce(lambda left, right: left | right, negative_conditions)
    invalid_voltage = F.col("voltage_v").isNotNull() & (F.col("voltage_v") <= F.lit(0.0))
    invalid_timestamp = F.col("event_ts").isNull()
    invalid_record = invalid_timestamp | malformed_numeric | negative_measurement | invalid_voltage

    raw_payload_columns = [
        "date_text",
        "time_text",
        *RAW_NUMERIC_COLUMNS.keys(),
    ]
    reason = F.concat_ws(
        ",",
        F.when(invalid_timestamp, F.lit("invalid_timestamp")),
        F.when(malformed_numeric, F.lit("malformed_numeric")),
        F.when(negative_measurement, F.lit("negative_measurement")),
        F.when(invalid_voltage, F.lit("non_positive_voltage")),
    )

    quarantine = typed.filter(invalid_record).select(
        F.lit(transform_run_id).alias("transform_run_id"),
        F.col("batch_id"),
        F.col("source_row"),
        reason.alias("reason"),
        F.to_json(F.struct(*[F.col(name) for name in raw_payload_columns])).alias("raw_record"),
        F.current_timestamp().alias("quarantined_at"),
    )

    measurement_columns = list(RAW_NUMERIC_COLUMNS.values())
    has_missing = reduce(
        lambda left, right: left | right,
        [F.col(name).isNull() for name in measurement_columns],
    )

    curated = (
        typed.filter(~invalid_record)
        .withColumn("estimated_energy_kwh", F.col("global_active_power_kw") / F.lit(60.0))
        .withColumn(
            "unmetered_energy_wh",
            (F.col("global_active_power_kw") * F.lit(1000.0) / F.lit(60.0))
            - F.col("sub_metering_1_wh")
            - F.col("sub_metering_2_wh")
            - F.col("sub_metering_3_wh"),
        )
        .withColumn("has_missing_measurement", has_missing)
        .select(
            F.lit(transform_run_id).alias("transform_run_id"),
            F.col("batch_id"),
            F.col("source_row"),
            F.col("event_ts"),
            *[F.col(name) for name in measurement_columns],
            F.col("unmetered_energy_wh"),
            F.col("estimated_energy_kwh"),
            F.col("has_missing_measurement"),
            F.current_timestamp().alias("processed_at"),
        )
    )
    return curated, quarantine


def aggregate_frames(
    curated: DataFrame,
    transform_run_id: str,
    batch_id: str,
) -> tuple[DataFrame, DataFrame]:
    complete_record = F.when(~F.col("has_missing_measurement"), F.lit(1)).otherwise(F.lit(0))

    hourly = (
        curated.withColumn("event_hour", F.date_trunc("hour", F.col("event_ts")))
        .groupBy("event_hour")
        .agg(
            F.sum("estimated_energy_kwh").alias("estimated_energy_kwh"),
            F.avg("global_active_power_kw").alias("avg_active_power_kw"),
            F.max("global_active_power_kw").alias("max_active_power_kw"),
            F.avg("voltage_v").alias("avg_voltage_v"),
            F.avg("global_intensity_a").alias("avg_intensity_a"),
            F.count(F.lit(1)).cast("long").alias("records_total"),
            F.sum(complete_record).cast("long").alias("records_complete"),
        )
        .select(
            F.lit(transform_run_id).alias("transform_run_id"),
            F.lit(batch_id).alias("batch_id"),
            "event_hour",
            "estimated_energy_kwh",
            "avg_active_power_kw",
            "max_active_power_kw",
            "avg_voltage_v",
            "avg_intensity_a",
            "records_total",
            "records_complete",
        )
    )

    daily = (
        curated.withColumn("event_date", F.to_date(F.col("event_ts")))
        .groupBy("event_date")
        .agg(
            F.sum("estimated_energy_kwh").alias("estimated_energy_kwh"),
            F.avg("global_active_power_kw").alias("avg_active_power_kw"),
            F.max("global_active_power_kw").alias("peak_active_power_kw"),
            F.avg("voltage_v").alias("avg_voltage_v"),
            F.avg("global_intensity_a").alias("avg_intensity_a"),
            F.count(F.lit(1)).cast("long").alias("records_total"),
            F.sum(complete_record).cast("long").alias("records_complete"),
        )
        .select(
            F.lit(transform_run_id).alias("transform_run_id"),
            F.lit(batch_id).alias("batch_id"),
            "event_date",
            "estimated_energy_kwh",
            "avg_active_power_kw",
            "peak_active_power_kw",
            "avg_voltage_v",
            "avg_intensity_a",
            "records_total",
            "records_complete",
        )
    )
    return hourly, daily


def open_jdbc_connection(spark: SparkSession, jdbc_url: str, user: str, password: str):
    java = spark.sparkContext._gateway.jvm
    java.java.lang.Class.forName("org.postgresql.Driver")
    return java.java.sql.DriverManager.getConnection(jdbc_url, user, password)


def execute_prepared(connection, sql: str, values: list[tuple[str, object]]) -> None:
    statement = connection.prepareStatement(sql)
    try:
        for index, (kind, value) in enumerate(values, start=1):
            if kind == "long":
                statement.setLong(index, int(value))
            else:
                statement.setString(index, str(value))
        statement.executeUpdate()
    finally:
        statement.close()


def write_jdbc(frame: DataFrame, table: str, jdbc_url: str, properties: dict[str, str]) -> None:
    frame.write.mode("append").jdbc(url=jdbc_url, table=table, properties=properties)


def run_transform() -> None:
    jdbc_url = os.environ["DB_JDBC_URL"]
    db_user = os.environ["DB_USER"]
    db_password = os.environ["DB_PASSWORD"]
    jdbc_partitions = int(os.getenv("SPARK_JDBC_PARTITIONS", "4"))
    shuffle_partitions = int(os.getenv("SPARK_SQL_SHUFFLE_PARTITIONS", "4"))
    transform_version = os.getenv("TRANSFORM_VERSION", "1.0.0")
    run_id = str(uuid.uuid4())

    spark = (
        SparkSession.builder.appName("household-energy-transform")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    jdbc_properties = {
        "user": db_user,
        "password": db_password,
        "driver": "org.postgresql.Driver",
        "fetchsize": "10000",
        "batchsize": "10000",
        "isolationLevel": "READ_COMMITTED",
        "numPartitions": str(jdbc_partitions),
    }

    batch = (
        spark.read.format("jdbc")
        .option("url", jdbc_url)
        .option(
            "query",
            """
            SELECT batch_id::text AS batch_id, source_checksum, ingested_rows
            FROM metadata.pipeline_batch
            WHERE status = 'complete'
            ORDER BY completed_at DESC
            LIMIT 1
            """,
        )
        .option("user", db_user)
        .option("password", db_password)
        .option("driver", "org.postgresql.Driver")
        .load()
        .first()
    )
    if batch is None:
        raise RuntimeError("No completed ingestion batch is available")

    batch_id = batch["batch_id"]
    source_checksum = batch["source_checksum"].strip()
    expected_rows = int(batch["ingested_rows"])

    connection = open_jdbc_connection(spark, jdbc_url, db_user, db_password)
    try:
        execute_prepared(
            connection,
            """
            INSERT INTO metadata.processing_run (
                run_id, batch_id, stage, version, status
            ) VALUES (?::uuid, ?::uuid, 'transform', ?, 'running')
            """,
            [("string", run_id), ("string", batch_id), ("string", transform_version)],
        )
    finally:
        connection.close()

    try:
        raw_query = f"""
            (
                SELECT batch_id::text AS batch_id, source_row, date_text, time_text,
                       global_active_power_text, global_reactive_power_text,
                       voltage_text, global_intensity_text, sub_metering_1_text,
                       sub_metering_2_text, sub_metering_3_text
                FROM raw.household_power
                WHERE batch_id = '{batch_id}'::uuid
            ) AS raw_batch
        """
        raw = (
            spark.read.format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", raw_query)
            .option("user", db_user)
            .option("password", db_password)
            .option("driver", "org.postgresql.Driver")
            .option("partitionColumn", "source_row")
            .option("lowerBound", "1")
            .option("upperBound", str(expected_rows))
            .option("numPartitions", str(jdbc_partitions))
            .option("fetchsize", "10000")
            .load()
        )

        input_rows = raw.count()
        if input_rows != expected_rows:
            raise RuntimeError(
                f"Spark input count mismatch: expected {expected_rows}, observed {input_rows}"
            )

        curated, quarantine = build_curated_frames(raw, run_id)
        curated = curated.persist(StorageLevel.MEMORY_AND_DISK)
        quarantine = quarantine.persist(StorageLevel.MEMORY_AND_DISK)

        curated_rows = curated.count()
        quarantine_rows = quarantine.count()
        if curated_rows + quarantine_rows != input_rows:
            raise RuntimeError("Curated and quarantine counts do not reconcile to Spark input")

        coverage = curated.agg(
            F.min("event_ts").alias("minimum_event_ts"),
            F.max("event_ts").alias("maximum_event_ts"),
            F.sum(
                F.when(F.col("has_missing_measurement"), F.lit(1)).otherwise(F.lit(0))
            ).alias("rows_with_missing_measurements"),
        ).first()

        hourly, daily = aggregate_frames(curated, run_id, batch_id)
        hourly = hourly.persist(StorageLevel.MEMORY_AND_DISK)
        daily = daily.persist(StorageLevel.MEMORY_AND_DISK)
        hourly_rows = hourly.count()
        daily_rows = daily.count()

        write_jdbc(curated, "curated.household_power", jdbc_url, jdbc_properties)
        if quarantine_rows:
            write_jdbc(quarantine, "quality.quarantine", jdbc_url, jdbc_properties)
        write_jdbc(hourly, "mart.hourly_energy", jdbc_url, jdbc_properties)
        write_jdbc(daily, "mart.daily_energy", jdbc_url, jdbc_properties)

        details = {
            "source_checksum": source_checksum,
            "spark_version": spark.version,
            "jdbc_partitions": jdbc_partitions,
            "shuffle_partitions": shuffle_partitions,
            "curated_rows": curated_rows,
            "quarantine_rows": quarantine_rows,
            "hourly_rows": hourly_rows,
            "daily_rows": daily_rows,
            "rows_with_missing_measurements": int(
                coverage["rows_with_missing_measurements"] or 0
            ),
            "minimum_event_ts": str(coverage["minimum_event_ts"]),
            "maximum_event_ts": str(coverage["maximum_event_ts"]),
        }
        connection = open_jdbc_connection(spark, jdbc_url, db_user, db_password)
        try:
            execute_prepared(
                connection,
                """
                UPDATE metadata.processing_run
                SET status = 'complete', input_rows = ?::bigint,
                    output_rows = ?::bigint, details = ?::jsonb,
                    completed_at = now(), error_message = NULL
                WHERE run_id = ?::uuid
                """,
                [
                    ("long", input_rows),
                    ("long", curated_rows + hourly_rows + daily_rows),
                    ("string", json.dumps(details, sort_keys=True)),
                    ("string", run_id),
                ],
            )
        finally:
            connection.close()

        LOGGER.info(
            "Spark transformation complete",
            extra=log_fields(transform_run_id=run_id, **details),
        )
    except Exception as error:
        connection = open_jdbc_connection(spark, jdbc_url, db_user, db_password)
        try:
            execute_prepared(
                connection,
                """
                UPDATE metadata.processing_run
                SET status = 'failed', completed_at = now(), error_message = ?
                WHERE run_id = ?::uuid
                """,
                [("string", str(error)[:4000]), ("string", run_id)],
            )
        finally:
            connection.close()
        raise
    finally:
        spark.stop()


def main() -> None:
    configure_logging()
    try:
        run_transform()
    except Exception:
        LOGGER.exception("Spark transformation failed")
        sys.exit(1)


if __name__ == "__main__":
    main()
