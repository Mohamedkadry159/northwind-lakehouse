"""SparkSession factory.

On Databricks we reuse the session the cluster already gives us: Delta is
installed and the Spark config is managed by the platform. Everywhere else we
build a local session and let delta-spark pull the matching Delta jars.
"""
from __future__ import annotations

import os
import sys

from pyspark.sql import SparkSession

from .config import Config

DELTA_EXTENSION = "io.delta.sql.DeltaSparkSessionExtension"
DELTA_CATALOG = "org.apache.spark.sql.delta.catalog.DeltaCatalog"


def is_databricks() -> bool:
    return bool(os.environ.get("DATABRICKS_RUNTIME_VERSION")) or "databricks" in sys.modules


def get_spark(cfg: Config) -> SparkSession:
    if is_databricks():
        spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
    else:
        # Imported here so the package is not required on a Databricks cluster.
        from delta import configure_spark_with_delta_pip

        builder = (
            SparkSession.builder.appName("northwind-lakehouse")
            .master(cfg.spark_master)
            .config("spark.sql.extensions", DELTA_EXTENSION)
            .config("spark.sql.catalog.spark_catalog", DELTA_CATALOG)
            .config("spark.sql.shuffle.partitions", str(cfg.shuffle_partitions))
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
        )
        spark = configure_spark_with_delta_pip(builder).getOrCreate()

    # Gold is written with INSERT OVERWRITE; dynamic mode replaces only the
    # partitions present in the new data, which is what makes reruns safe.
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    spark.sparkContext.setLogLevel("ERROR")
    return spark
