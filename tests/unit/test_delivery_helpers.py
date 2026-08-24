from __future__ import annotations

import json
from datetime import date, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from energy_pipeline.deliver import (
    rows_to_table,
    sha256_file,
    write_json_atomic,
    write_parquet_atomic,
)


def test_atomic_json_and_parquet_writes(tmp_path: Path) -> None:
    json_path = tmp_path / "manifest.json"
    parquet_path = tmp_path / "features.parquet"

    write_json_atomic(json_path, {"rows": 2, "status": "complete"})
    write_parquet_atomic(
        parquet_path,
        pa.Table.from_pylist([{"value": 1.0}, {"value": 2.0}]),
    )

    assert json.loads(json_path.read_text(encoding="utf-8"))["rows"] == 2
    assert pq.read_table(parquet_path).num_rows == 2
    assert pa.types.is_floating(pq.read_schema(parquet_path).field("value").type)
    assert len(sha256_file(parquet_path)) == 64
    assert not list(tmp_path.glob("*.part"))


def test_rows_to_table_preserves_analytics_time_types() -> None:
    table = rows_to_table(
        [
            {
                "event_date": date(2026, 8, 24),
                "event_hour": datetime(2026, 8, 24, 12, 0, 0),
            }
        ]
    )

    assert pa.types.is_date32(table.schema.field("event_date").type)
    assert pa.types.is_timestamp(table.schema.field("event_hour").type)
