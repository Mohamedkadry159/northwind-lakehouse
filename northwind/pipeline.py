"""Pipeline entry point: bronze -> silver (with checks) -> gold.

One call to run() does the whole thing. Rerunning it is safe by design: bronze
is a snapshot overwrite, silver is a key-based merge, gold is a partitioned
overwrite. The quality checks run between layers, so a bad load stops before it
reaches a table someone reads.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Dict, List, Optional

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from . import audit, bronze, gold, quality, silver
from .config import Config
from .quality import CheckResult
from .session import get_spark


def _money(df, col):
    return float(df.agg(F.sum(col)).first()[0] or 0)


def run(spark: Optional[SparkSession] = None, cfg: Optional[Config] = None,
        run_id: Optional[str] = None, verbose: bool = True) -> Dict:
    cfg = cfg or Config.from_env()
    spark = spark or get_spark(cfg)
    run_id = run_id or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    if verbose:
        print(f"run_id        {run_id}")
        print(f"raw_dir       {cfg.raw_dir}")
        print(f"storage_root  {cfg.storage_root}\n")

    counts: Dict[str, int] = {}
    checks: List[CheckResult] = []

    # ---------------------------------------------------------------- bronze
    if verbose:
        print("bronze: loading raw extract")
    for name, rows in bronze.load(spark, cfg, run_id).items():
        counts[f"bronze.{name}"] = rows
        audit.record(spark, cfg, run_id, "bronze", name, rows)
        if verbose:
            print(f"  bronze.{name:<14} {rows:>6} rows")

    raw_orders = bronze.read(spark, cfg, "orders")
    raw_items = bronze.read(spark, cfg, "order_details")
    raw_products = bronze.read(spark, cfg, "products")
    raw_categories = bronze.read(spark, cfg, "categories")

    # ---------------------------------------------------------------- silver
    if verbose:
        print("\nsilver: typing, deduplicating, checking")

    orders, orders_rejected = silver.clean_orders(raw_orders)
    items, items_rejected = silver.clean_order_items(raw_items)
    products, products_rejected = silver.clean_products(raw_products)
    categories, categories_rejected = silver.clean_categories(raw_categories)

    # Each quality check is an action. Without caching, every check would re-read
    # the source files and re-run the whole transform chain behind it.
    for frame in (orders, items, products, categories):
        frame.cache()

    orders_rows = orders.count()
    items_rows = items.count()
    products_rows = products.count()
    categories_rows = categories.count()

    rejects = {
        "orders": silver.append_rejects(spark, cfg, run_id, "orders", orders_rejected),
        "order_details": silver.append_rejects(spark, cfg, run_id, "order_details", items_rejected),
        "products": silver.append_rejects(spark, cfg, run_id, "products", products_rejected),
        "categories": silver.append_rejects(spark, cfg, run_id, "categories", categories_rejected),
    }

    # Structural checks: a duplicate key here means the merge would multiply rows,
    # and a null in a join key means revenue silently disappears from gold.
    checks.append(quality.unique_key(orders, ["order_id"], "silver.orders"))
    checks.append(quality.no_nulls(orders, ["order_id", "order_date", "customer_id"], "silver.orders"))
    checks.append(quality.unique_key(items, ["order_id", "product_id"], "silver.order_items"))
    checks.append(quality.no_nulls(items, ["order_id", "product_id", "quantity"], "silver.order_items"))
    checks.append(quality.non_negative(items, "net_amount", "silver.order_items"))
    checks.append(quality.within_range(items, "discount", 0, 1, "silver.order_items"))
    checks.append(quality.referential_integrity(items, orders, "order_id", "order_id",
                                                "silver.order_items"))
    checks.append(quality.referential_integrity(items, products, "product_id", "product_id",
                                                "silver.order_items"))
    checks.append(quality.unique_key(products, ["product_id"], "silver.products"))
    checks.append(quality.no_nulls(products, ["product_id", "product_name"], "silver.products"))

    # Nothing may vanish between bronze and silver: silver must hold exactly the
    # distinct keys bronze held.
    distinct_bronze_orders = raw_orders.select(F.col("OrderID").cast("int").alias("order_id")) \
        .filter(F.col("order_id").isNotNull()).distinct().count()
    checks.append(quality.row_drop_within(distinct_bronze_orders, orders_rows, 0.0,
                                          "silver.orders", name="no rows lost vs bronze"))
    distinct_bronze_lines = raw_items.select(
        F.col("OrderID").cast("int").alias("order_id"),
        F.col("ProductID").cast("int").alias("product_id")).distinct().count()
    checks.append(quality.row_drop_within(distinct_bronze_lines, items_rows, 0.0,
                                          "silver.order_items", name="no rows lost vs bronze"))

    # Guard against a source that quietly shrank since the last good run.
    checks.append(quality.row_drop_within(
        audit.previous_row_count(spark, cfg, "silver", "orders"), orders_rows,
        cfg.max_row_drop_ratio, "silver.orders"))
    checks.append(quality.row_drop_within(
        audit.previous_row_count(spark, cfg, "silver", "order_items"), items_rows,
        cfg.max_row_drop_ratio, "silver.order_items"))

    # Bad rows are quarantined, but a table that is mostly rejects is a broken feed.
    checks.append(quality.reject_ratio(rejects["orders"], orders_rows, cfg.max_reject_ratio,
                                       "silver.orders"))
    checks.append(quality.reject_ratio(rejects["order_details"], items_rows,
                                       cfg.max_reject_ratio, "silver.order_items"))

    quality.enforce(checks)

    silver.upsert(spark, orders, cfg.table_path("silver", "orders"), ["order_id"])
    silver.upsert(spark, items, cfg.table_path("silver", "order_items"),
                  ["order_id", "product_id"])
    silver.upsert(spark, products, cfg.table_path("silver", "products"), ["product_id"])
    silver.upsert(spark, categories, cfg.table_path("silver", "categories"), ["category_id"])

    for name, rows in [("orders", orders_rows), ("order_items", items_rows),
                       ("products", products_rows), ("categories", categories_rows)]:
        counts[f"silver.{name}"] = rows
        audit.record(spark, cfg, run_id, "silver", name, rows)
        if verbose:
            print(f"  silver.{name:<14} {rows:>6} rows")

    # ------------------------------------------------------------------ gold
    if verbose:
        print("\ngold: rebuilding aggregates")

    silver_orders = silver.read(spark, cfg, "orders")
    silver_items = silver.read(spark, cfg, "order_items")
    silver_products = silver.read(spark, cfg, "products")
    silver_categories = silver.read(spark, cfg, "categories")

    monthly = gold.sales_by_month(silver_orders, silver_items)
    by_product = gold.sales_by_product(silver_items, silver_products, silver_categories)

    monthly_rows = monthly.count()
    by_product_rows = by_product.count()

    # The aggregates must reconcile to the detail they came from. Gold rounds
    # each row to cents, so allow at most half a cent of drift per row.
    silver_net = _money(silver_items, "net_amount")
    checks.append(quality.totals_match(
        _money(monthly, "net_revenue"), silver_net, 0.01 * monthly_rows,
        "net revenue reconciles to silver", "gold.sales_by_month"))
    checks.append(quality.totals_match(
        _money(by_product, "net_revenue"), silver_net, 0.01 * by_product_rows,
        "net revenue reconciles to silver", "gold.sales_by_product"))
    checks.append(quality.unique_key(monthly, ["order_month_start"], "gold.sales_by_month"))
    checks.append(quality.unique_key(by_product, ["product_id"], "gold.sales_by_product"))

    quality.enforce(checks)

    gold.write_monthly(spark, monthly, cfg.table_path("gold", "sales_by_month"))
    gold.write_products(spark, by_product, cfg.table_path("gold", "sales_by_product"))

    for name, rows in [("sales_by_month", monthly_rows), ("sales_by_product", by_product_rows)]:
        counts[f"gold.{name}"] = rows
        audit.record(spark, cfg, run_id, "gold", name, rows)
        if verbose:
            print(f"  gold.{name:<14} {rows:>6} rows")

    for frame in (orders, items, products, categories):
        frame.unpersist()

    summary = {
        "run_id": run_id,
        "counts": counts,
        "checks_passed": sum(1 for c in checks if c.passed),
        "checks_total": len(checks),
        "net_revenue": _money(silver_items, "net_amount"),
    }
    if verbose:
        print()
        quality.report(checks)
        print(f"\n{summary['checks_passed']}/{summary['checks_total']} checks passed, "
              f"net revenue {summary['net_revenue']:,.2f}")
    return summary
