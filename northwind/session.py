"""SparkSession factory.

On Databricks we reuse the session the platform already gives us: Delta is
installed and the Spark config is managed for us. Everywhere else we build a
local session and let delta-spark pull the matching Delta jars.

Databricks Free Edition runs on serverless compute, which is Spark Connect only:
there is no SparkContext, and only a short list of Spark confs may be set. So the
two classic-only steps below (the log level and the partition overwrite conf) are
guarded instead of assumed.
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


def has_spark_context(spark: SparkSession) -> bool:
    """False on Spark Connect, which serverless compute uses instead of classic Spark."""
    try:
        return spark.sparkContext is not None
    except Exception:
        return False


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

    if has_spark_context(spark):
        # Gold is written with INSERT OVERWRITE; dynamic mode replaces only the
        # partitions present in the new data, which is what makes reruns safe.
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
        spark.sparkContext.setLogLevel("ERROR")
    else:
        # Serverless: the conf above is rejected and there is no SparkContext.
        # The same overwrite behaviour is set as a writer option in
        # gold.write_monthly. ANSI mode is on by default there, and silver relies
        # on a bad cast becoming NULL so the row lands in _control/rejects instead
        # of failing the run, so it is turned off to match the local run.
        spark.conf.set("spark.sql.ansi.enabled", "false")
    return spark
