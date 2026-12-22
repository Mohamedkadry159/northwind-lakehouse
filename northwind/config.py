"""Pipeline configuration.

Every path is resolved from an environment variable so the same code runs on a
laptop and on Databricks without edits. The defaults assume you run from the
project root.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def join_path(base: str, *parts: str) -> str:
    """Join path fragments without mangling URI-style roots such as dbfs:/."""
    return "/".join([base.rstrip("/"), *[str(p).strip("/") for p in parts]])


@dataclass(frozen=True)
class Config:
    raw_dir: str
    storage_root: str
    spark_master: str = "local[*]"
    shuffle_partitions: int = 8
    # A silver table may not shrink by more than this share of its previous run.
    max_row_drop_ratio: float = 0.10
    # Share of rejected rows tolerated per table before the run is stopped.
    max_reject_ratio: float = 0.02

    @classmethod
    def from_env(cls) -> "Config":
        return cls(
            raw_dir=os.environ.get("NORTHWIND_RAW_DIR", str(PROJECT_ROOT / "data" / "raw")),
            storage_root=os.environ.get("NORTHWIND_STORAGE_ROOT", str(PROJECT_ROOT / "lakehouse")),
            spark_master=os.environ.get("NORTHWIND_SPARK_MASTER", "local[*]"),
            shuffle_partitions=int(os.environ.get("NORTHWIND_SHUFFLE_PARTITIONS", "8")),
            max_row_drop_ratio=float(os.environ.get("NORTHWIND_MAX_ROW_DROP_RATIO", "0.10")),
            max_reject_ratio=float(os.environ.get("NORTHWIND_MAX_REJECT_RATIO", "0.02")),
        )

    def table_path(self, layer: str, name: str) -> str:
        """Absolute path of a Delta table, e.g. <root>/silver/orders."""
        return join_path(self.storage_root, layer, name)

    def raw_file(self, name: str) -> str:
        return join_path(self.raw_dir, f"{name}.csv")
