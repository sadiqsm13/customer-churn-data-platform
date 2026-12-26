from __future__ import annotations

from pathlib import Path

import pytest


@pytest.fixture
def tmp_lakehouse(tmp_path: Path) -> dict[str, Path]:
    return {
        "root": tmp_path,
        "raw_dir": tmp_path / "raw",
        "bronze_dir": tmp_path / "bronze",
        "silver_dir": tmp_path / "silver",
        "dlq_dir": tmp_path / "dlq",
        "warehouse_path": tmp_path / "warehouse" / "test.duckdb",
        "spool_dir": tmp_path / "spool",
    }
