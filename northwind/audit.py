"""Run audit.

Every run appends one row per table it writes. The pipeline reads the previous
successful row count back from here for its row-drop guard, so a table that
suddenly loses rows fails the next run instead of quietly publishing less data.
"""
from __future__ import annotations

from typing import Optional

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from delta.tables import DeltaTable

from .config import Config

HISTORY_NAME = "run_history"
AUDIT_SCHEMA = "run_id string, layer string, table_name string, row_count long, status string"


def _path(cfg: Config) -> str:
    return cfg.table_path("_control", HISTORY_NAME)


def record(spark: SparkSession, cfg: Config, run_id: str, layer: str, table: str,
           rows: int, status: str = "success") -> None:
    path = _path(cfg)
    df = (spark.createDataFrame([(run_id, layer, table, int(rows), status)], AUDIT_SCHEMA)
          .withColumn("recorded_at", F.current_timestamp()))
    mode = "append" if DeltaTable.isDeltaTable(spark, path) else "errorifexists"
    df.write.format("delta").mode(mode).save(path)


def previous_row_count(spark: SparkSession, cfg: Config, layer: str, table: str) -> Optional[int]:
    """Row count of the last successful write of this table, if there was one."""
    path = _path(cfg)
    if not DeltaTable.isDeltaTable(spark, path):
        return None
    rows = (spark.read.format("delta").load(path)
            .filter((F.col("layer") == layer) & (F.col("table_name") == table)
                    & (F.col("status") == "success"))
            .orderBy(F.col("recorded_at").desc())
            .limit(1)
            .collect())
    return int(rows[0]["row_count"]) if rows else None
