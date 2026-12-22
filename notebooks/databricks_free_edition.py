# Databricks notebook source
# MAGIC %md
# MAGIC # Northwind lakehouse on Databricks Free Edition
# MAGIC
# MAGIC Runs the same pipeline that runs locally. Two things to set first:
# MAGIC
# MAGIC 1. `REPO` - where this repo lives in your workspace (a Git folder or an import).
# MAGIC 2. `STORAGE_ROOT` - a Unity Catalog volume path. Create the volume once under
# MAGIC    Catalog > your schema > Create volume, then use `/Volumes/<catalog>/<schema>/<volume>`.
# MAGIC
# MAGIC Serverless compute already includes Delta, so there is nothing to install.

# COMMAND ----------

import os
import sys

REPO = "/Workspace/Users/you@example.com/northwind-lakehouse"   # <- change me
STORAGE_ROOT = "/Volumes/workspace/default/northwind"           # <- change me

sys.path.insert(0, REPO)
os.environ["NORTHWIND_RAW_DIR"] = f"{REPO}/data/raw"
os.environ["NORTHWIND_STORAGE_ROOT"] = STORAGE_ROOT

# COMMAND ----------

from northwind.pipeline import run

summary = run()
summary["counts"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query the gold tables

# COMMAND ----------

monthly = spark.read.format("delta").load(f"{STORAGE_ROOT}/gold/sales_by_month")
display(monthly.orderBy("order_month_start"))

# COMMAND ----------

by_product = spark.read.format("delta").load(f"{STORAGE_ROOT}/gold/sales_by_product")
display(by_product.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Delta time travel
# MAGIC Every run is a new version of the table. This reads the previous one.

# COMMAND ----------

from delta.tables import DeltaTable

path = f"{STORAGE_ROOT}/silver/orders"
history = DeltaTable.forPath(spark, path).history()
display(history.select("version", "timestamp", "operation"))

previous = spark.read.format("delta").option("versionAsOf", 0).load(path)
previous.count()
