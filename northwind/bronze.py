"""Bronze layer: the raw extract, loaded as-is.

Bronze is a full snapshot of the source files, so the write is a plain
overwrite. That is already idempotent: the table holds exactly what the extract
holds, no matter how many times the load runs. Nothing is cleaned here - the
only additions are ingestion metadata columns that make a row traceable back to
the file and run that produced it.
"""
from __future__ import annotations

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from .config import Config
from .schemas import BRONZE_SCHEMAS


def load_table(spark: SparkSession, cfg: Config, name: str, batch_id: str) -> int:
    path = cfg.raw_file(name)
    if not os.path.exists(path):
        raise FileNotFoundError(f"missing source file: {path}")

    df = (spark.read.option("header", True)
          .option("encoding", "UTF-8")
          .schema(BRONZE_SCHEMAS[name])
          .csv(path))

    rows = df.count()
    if rows == 0:
        # An empty extract is almost always a broken upstream export, and
        # overwriting bronze with it would destroy a good table.
        raise ValueError(f"{path} has no data rows; refusing to overwrite bronze.{name}")

    df = (df.withColumn("_source_file", F.lit(os.path.basename(path)))
          .withColumn("_ingest_ts", F.current_timestamp())
          .withColumn("_batch_id", F.lit(batch_id)))

    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .save(cfg.table_path("bronze", name))
    return rows


def load(spark: SparkSession, cfg: Config, batch_id: str) -> dict:
    return {name: load_table(spark, cfg, name, batch_id) for name in BRONZE_SCHEMAS}


def read(spark: SparkSession, cfg: Config, name: str):
    return spark.read.format("delta").load(cfg.table_path("bronze", name))
