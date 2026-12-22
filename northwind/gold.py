"""Gold layer: the two tables an analyst or a BI tool actually reads.

sales_by_month   - one row per calendar month, revenue and volume
sales_by_product - one row per product, with category and share of revenue

Both are derived tables: they hold no state of their own, so the correct write
is a full recompute. The monthly table is partitioned by year and written with
INSERT OVERWRITE in dynamic partition mode, so a rerun replaces only the
partitions it recomputed. The product table is small and is overwritten whole.
Either way, running the pipeline twice leaves the same rows behind.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F


def sales_by_month(orders: DataFrame, items: DataFrame) -> DataFrame:
    joined = items.join(
        orders.select("order_id", "order_year", "order_month_start"), on="order_id", how="inner")

    monthly = joined.groupBy("order_year", "order_month_start").agg(
        F.countDistinct("order_id").alias("orders_count"),
        F.sum("quantity").alias("units_sold"),
        F.sum("gross_amount").alias("gross_revenue"),
        F.sum("discount_amount").alias("discount_amount"),
        F.sum("net_amount").alias("net_revenue"),
    )

    return monthly.select(
        F.col("order_year"),
        F.col("order_month_start"),
        F.col("orders_count"),
        F.col("units_sold"),
        F.round("gross_revenue", 2).alias("gross_revenue"),
        F.round("discount_amount", 2).alias("discount_amount"),
        F.round("net_revenue", 2).alias("net_revenue"),
        F.round(F.col("net_revenue") / F.col("orders_count"), 2).alias("avg_order_value"),
    )


def sales_by_product(items: DataFrame, products: DataFrame, categories: DataFrame) -> DataFrame:
    joined = (items.join(products.select("product_id", "product_name", "category_id"),
                         on="product_id", how="inner")
              .join(categories.select("category_id", "category_name"),
                    on="category_id", how="left"))

    per_product = joined.groupBy("product_id", "product_name", "category_name").agg(
        F.sum("quantity").alias("units_sold"),
        F.countDistinct("order_id").alias("orders_count"),
        F.round(F.sum("net_amount"), 2).alias("net_revenue"),
    )

    total = per_product.agg(F.sum("net_revenue")).first()[0] or 0
    total = float(total)
    in_category = Window.partitionBy("category_name").orderBy(F.col("net_revenue").desc(),
                                                              F.col("product_id"))

    return (per_product
            .withColumn("revenue_share",
                        F.round(F.col("net_revenue") / F.lit(total), 4) if total else F.lit(0.0))
            .withColumn("rank_in_category", F.row_number().over(in_category))
            .orderBy(F.col("net_revenue").desc(), F.col("product_id")))


def write_monthly(spark: SparkSession, df: DataFrame, path: str) -> None:
    # partitionOverwriteMode is a writer option, not a session conf: serverless
    # compute refuses to set the conf, and this keeps the rerun behaviour the same.
    (df.write.format("delta").mode("overwrite")
     .option("partitionOverwriteMode", "dynamic")
     .partitionBy("order_year")
     .save(path))


def write_products(spark: SparkSession, df: DataFrame, path: str) -> None:
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
     .save(path))
