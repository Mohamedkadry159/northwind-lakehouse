# Databricks notebook source
# MAGIC %md
# MAGIC # Northwind lakehouse on Databricks Free Edition
# MAGIC
# MAGIC Runs the same pipeline that runs locally. Two things to set first:
# MAGIC
# MAGIC 1. `REPO` - the workspace path of this repo as a Git folder (Workspace > Create > Git folder).
# MAGIC    It is used for Python imports only.
# MAGIC 2. `VOLUME_ROOT` - a Unity Catalog volume path. Create the volume once under
# MAGIC    Catalog > your schema > Create volume, then use `/Volumes/<catalog>/<schema>/<volume>`.
# MAGIC
# MAGIC Free Edition runs on serverless compute, so the CSV inputs are staged in the
# MAGIC volume rather than read from the Git folder, and every table is written there.
# MAGIC Serverless already includes Delta, so there is nothing to install.

# COMMAND ----------

import os
import shutil
import sys

REPO = "/Workspace/Users/you@example.com/northwind-lakehouse"  # <- change me (Git folder)
VOLUME_ROOT = "/Volumes/workspace/default/northwind"  # <- change me (Unity Catalog volume)

RAW_VOLUME = f"{VOLUME_ROOT}/raw"

# The workspace path is for Python imports only.
sys.path.insert(0, REPO)

# Stage the extract in the volume. Copying the same four files again changes
# nothing, so this cell is safe to rerun.
os.makedirs(RAW_VOLUME, exist_ok=True)
for name in ("orders.csv", "order_details.csv", "products.csv", "categories.csv"):
    shutil.copy(f"{REPO}/data/raw/{name}", f"{RAW_VOLUME}/{name}")

os.environ["NORTHWIND_RAW_DIR"] = RAW_VOLUME
os.environ["NORTHWIND_STORAGE_ROOT"] = VOLUME_ROOT

print("raw files ", RAW_VOLUME)
print("tables    ", VOLUME_ROOT)

# COMMAND ----------

from northwind.pipeline import run

summary = run()
summary["counts"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query the gold tables

# COMMAND ----------

monthly = spark.read.format("delta").load(f"{VOLUME_ROOT}/gold/sales_by_month")
display(monthly.orderBy("order_month_start"))

# COMMAND ----------

by_product = spark.read.format("delta").load(f"{VOLUME_ROOT}/gold/sales_by_product")
display(by_product.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Delta time travel
# MAGIC Every run is a new version of the table. This reads the previous one.

# COMMAND ----------

from delta.tables import DeltaTable

path = f"{VOLUME_ROOT}/silver/orders"
history = DeltaTable.forPath(spark, path).history()
display(history.select("version", "timestamp", "operation"))

previous = spark.read.format("delta").option("versionAsOf", 0).load(path)
previous.count()
