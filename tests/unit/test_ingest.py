from __future__ import annotations

import hashlib
import uuid
from pathlib import Path

from energy_pipeline.ingest import batch_id_for_checksum, sha256_file


def test_sha256_file(tmp_path: Path) -> None:
    source = tmp_path / "source.bin"
    source.write_bytes(b"household-energy")

    assert sha256_file(source) == hashlib.sha256(b"household-energy").hexdigest()


def test_batch_id_is_deterministic_and_source_specific() -> None:
    checksum = "a" * 64
    first = batch_id_for_checksum(checksum)
    second = batch_id_for_checksum(checksum)

    assert isinstance(first, uuid.UUID)
    assert first == second
    assert first != batch_id_for_checksum("b" * 64)
