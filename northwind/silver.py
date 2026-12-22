"""Silver layer: typed, deduplicated, validated.

Two things happen here that matter more than the casting:

1. Deduplication. The source is an extract, so the same business key can arrive
   more than once (a re-sent file, a corrected row). We keep one row per key,
   taking the most recently ingested version, so a rerun of the pipeline cannot
   change the row count.
2. Rejects. Rows that cannot be typed or that violate a business rule are
   written to a rejects table with a reason instead of being silently dropped.

Writes use a Delta MERGE on the business key: matched rows are updated, new
keys are inserted, and nothing is ever appended twice.
"""
from __future__ import annotations

from typing import Tuple

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from .config import Config

META_COLS = ("_source_file", "_ingest_ts", "_batch_id")
MONEY = DecimalType(18, 2)


def _trim_strings(df: DataFrame) -> DataFrame:
    """Trim whitespace in text columns; an untrimmed key silently breaks joins."""
    string_cols = [c for c, t in df.dtypes if t == "string" and c not in META_COLS]
    return df.select(*[(F.trim(F.col(c)).alias(c) if c in string_cols else F.col(c))
                       for c in df.columns])


def _dedupe(df: DataFrame, keys, latest_first=True) -> DataFrame:
    order = [F.col("_ingest_ts").desc(), F.col("_source_file").desc()] if latest_first else []
    window = Window.partitionBy(*keys).orderBy(*order)
    return (df.withColumn("_row_number", F.row_number().over(window))
            .filter(F.col("_row_number") == 1)
            .drop("_row_number"))


def clean_orders(raw: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Type orders, split out unusable rows, keep one row per order."""
    typed = _trim_strings(raw).select(
        F.col("OrderID").cast("int").alias("order_id"),
        F.upper(F.col("CustomerID")).alias("customer_id"),
        F.col("EmployeeID").cast("int").alias("employee_id"),
        F.to_date(F.col("OrderDate")).alias("order_date"),
        F.to_date(F.col("RequiredDate")).alias("required_date"),
        F.to_date(F.col("ShippedDate")).alias("shipped_date"),
        F.col("ShipVia").cast("int").alias("shipper_id"),
        F.col("Freight").cast(MONEY).alias("freight_amount"),
        F.col("ShipName").alias("ship_name"),
        F.col("ShipCity").alias("ship_city"),
        F.col("ShipRegion").alias("ship_region"),
        F.col("ShipPostalCode").alias("ship_postal_code"),
        F.col("ShipCountry").alias("ship_country"),
        *[F.col(c) for c in META_COLS],
    )

    unusable = F.col("order_id").isNull() | F.col("order_date").isNull()
    rejected = (typed.filter(unusable)
                .withColumn("_reject_reason",
                            F.lit("order_id or order_date missing / unparseable")))

    clean = (_dedupe(typed.filter(~unusable), ["order_id"])
             .withColumn("order_year", F.year("order_date"))
             .withColumn("order_month", F.month("order_date"))
             .withColumn("order_month_start", F.trunc("order_date", "month"))
             .withColumn("days_to_ship", F.datediff("shipped_date", "order_date"))
             .withColumn("is_shipped", F.col("shipped_date").isNotNull()))
    return clean, rejected


def clean_order_items(raw: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Type order lines, reject impossible values, keep one row per (order, product)."""
    typed = _trim_strings(raw).select(
        F.col("OrderID").cast("int").alias("order_id"),
        F.col("ProductID").cast("int").alias("product_id"),
        F.col("UnitPrice").cast(MONEY).alias("unit_price"),
        F.col("Quantity").cast("int").alias("quantity"),
        F.col("Discount").cast(DecimalType(9, 4)).alias("discount"),
        *[F.col(c) for c in META_COLS],
    )

    missing_key = F.col("order_id").isNull() | F.col("product_id").isNull()
    bad_price = F.col("unit_price").isNull() | (F.col("unit_price") < 0)
    bad_quantity = F.col("quantity").isNull() | (F.col("quantity") <= 0)
    bad_discount = (F.col("discount").isNull() | (F.col("discount") < 0) | (F.col("discount") > 1))
    unusable = missing_key | bad_price | bad_quantity | bad_discount

    rejected = (typed.filter(unusable)
                .withColumn("_reject_reason",
                            F.when(missing_key, F.lit("order_id or product_id missing"))
                            .when(bad_price, F.lit("unit_price missing or negative"))
                            .when(bad_quantity, F.lit("quantity missing or not positive"))
                            .otherwise(F.lit("discount outside 0..1"))))

    # Line amounts are kept at full precision so totals reconcile exactly;
    # rounding to cents happens once, in the gold tables.
    gross = F.col("quantity").cast(DecimalType(18, 4)) * F.col("unit_price")
    clean = (_dedupe(typed.filter(~unusable), ["order_id", "product_id"])
             .withColumn("gross_amount", gross.cast(DecimalType(20, 4)))
             .withColumn("discount_amount", (gross * F.col("discount")).cast(DecimalType(20, 4)))
             .withColumn("net_amount",
                         (gross * (F.lit(1) - F.col("discount"))).cast(DecimalType(20, 4))))
    return clean, rejected


def clean_products(raw: DataFrame) -> Tuple[DataFrame, DataFrame]:
    typed = _trim_strings(raw).select(
        F.col("ProductID").cast("int").alias("product_id"),
        F.col("ProductName").alias("product_name"),
        F.col("SupplierID").cast("int").alias("supplier_id"),
        F.col("CategoryID").cast("int").alias("category_id"),
        F.col("QuantityPerUnit").alias("quantity_per_unit"),
        F.col("UnitPrice").cast(MONEY).alias("unit_price"),
        F.col("UnitsInStock").cast("int").alias("units_in_stock"),
        F.col("UnitsOnOrder").cast("int").alias("units_on_order"),
        F.col("ReorderLevel").cast("int").alias("reorder_level"),
        F.coalesce(F.col("Discontinued").cast("int") == 1, F.lit(False)).alias("is_discontinued"),
        *[F.col(c) for c in META_COLS],
    )

    unusable = F.col("product_id").isNull() | F.col("product_name").isNull() \
        | (F.length(F.col("product_name")) == 0)
    rejected = typed.filter(unusable).withColumn("_reject_reason",
                                                 F.lit("product_id or product_name missing"))
    return _dedupe(typed.filter(~unusable), ["product_id"]), rejected


def clean_categories(raw: DataFrame) -> Tuple[DataFrame, DataFrame]:
    typed = _trim_strings(raw).select(
        F.col("CategoryID").cast("int").alias("category_id"),
        F.col("CategoryName").alias("category_name"),
        F.col("Description").alias("description"),
        *[F.col(c) for c in META_COLS],
    )
    unusable = F.col("category_id").isNull() | F.col("category_name").isNull()
    rejected = typed.filter(unusable).withColumn("_reject_reason",
                                                 F.lit("category_id or category_name missing"))
    return _dedupe(typed.filter(~unusable), ["category_id"]), rejected


def upsert(spark: SparkSession, df: DataFrame, path: str, keys) -> None:
    """Insert-or-update by business key. This is what makes a rerun a no-op."""
    if not DeltaTable.isDeltaTable(spark, path):
        df.write.format("delta").save(path)
        return
    condition = " AND ".join(f"target.`{k}` = source.`{k}`" for k in keys)
    (DeltaTable.forPath(spark, path).alias("target")
     .merge(df.alias("source"), condition)
     .whenMatchedUpdateAll()
     .whenNotMatchedInsertAll()
     # The source is a full extract, so a key that is gone upstream should be
     # gone here too; otherwise silver slowly drifts away from its source.
     .whenNotMatchedBySourceDelete()
     .execute())


def append_rejects(spark: SparkSession, cfg: Config, run_id: str, source: str,
                   rejects: DataFrame) -> int:
    """Keep rejected rows for inspection instead of dropping them."""
    rows = rejects.count()
    if rows == 0:
        return 0
    path = cfg.table_path("_control", "rejects")
    out = (rejects.withColumn("_run_id", F.lit(run_id))
           .withColumn("_source_table", F.lit(source))
           .withColumn("_rejected_at", F.current_timestamp()))
    mode = "append" if DeltaTable.isDeltaTable(spark, path) else "errorifexists"
    out.write.format("delta").mode(mode).save(path)
    return rows


def read(spark: SparkSession, cfg: Config, name: str) -> DataFrame:
    return spark.read.format("delta").load(cfg.table_path("silver", name))
