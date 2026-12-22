"""Tests for the transformations, the merge, and the quality gate.

They run on a local Spark session and a throwaway storage directory, so
`pytest` needs no cluster and no network beyond the Delta jars.
"""
from __future__ import annotations

from datetime import datetime

import pytest
from pyspark.sql import Row

from northwind import gold, quality, silver
from northwind.config import Config
from northwind.schemas import BRONZE_SCHEMAS
from northwind.session import get_spark

ORDERS_SCHEMA = BRONZE_SCHEMAS["orders"] + ", _source_file string, _ingest_ts timestamp, _batch_id string"
ITEMS_SCHEMA = BRONZE_SCHEMAS["order_details"] + ", _source_file string, _ingest_ts timestamp, _batch_id string"
PRODUCTS_SCHEMA = BRONZE_SCHEMAS["products"] + ", _source_file string, _ingest_ts timestamp, _batch_id string"
CATEGORIES_SCHEMA = BRONZE_SCHEMAS["categories"] + ", _source_file string, _ingest_ts timestamp, _batch_id string"


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    cfg = Config(raw_dir="data/raw",
                 storage_root=str(tmp_path_factory.mktemp("lakehouse")),
                 spark_master="local[2]",
                 shuffle_partitions=2)
    session = get_spark(cfg)
    yield session
    session.stop()


@pytest.fixture(scope="session")
def cfg(tmp_path_factory):
    return Config(raw_dir="data/raw",
                  storage_root=str(tmp_path_factory.mktemp("lakehouse-tables")),
                  spark_master="local[2]",
                  shuffle_partitions=2)


def order(order_id, freight, ingested, batch="b1"):
    return Row(OrderID=str(order_id), CustomerID="VINET", EmployeeID="5", OrderDate="1996-07-04",
               RequiredDate="1996-08-01", ShippedDate="1996-07-16", ShipVia="3",
               Freight=freight, ShipName="Vins", ShipAddress="1 rue", ShipCity="Reims",
               ShipRegion=None, ShipPostalCode="51100", ShipCountry="France",
               _source_file="orders.csv", _ingest_ts=ingested, _batch_id=batch)


def item(order_id, product_id, price, quantity, discount, ingested=None):
    return Row(OrderID=str(order_id), ProductID=str(product_id), UnitPrice=str(price),
               Quantity=str(quantity), Discount=str(discount), _source_file="order_details.csv",
               _ingest_ts=ingested or datetime(2026, 1, 1), _batch_id="b1")


def test_duplicate_order_keeps_the_latest_ingest(spark):
    raw = spark.createDataFrame([
        order(10248, "32.38", datetime(2026, 1, 1)),
        order(10248, "99.99", datetime(2026, 2, 1), batch="b2"),
    ], ORDERS_SCHEMA)

    clean, rejected = silver.clean_orders(raw)

    assert clean.count() == 1
    assert rejected.count() == 0
    assert float(clean.first()["freight_amount"]) == 99.99


def test_order_without_date_is_rejected_not_dropped_silently(spark):
    bad = order(10249, "10.00", datetime(2026, 1, 1)).asDict()
    bad["OrderDate"] = "not-a-date"
    raw = spark.createDataFrame([Row(**bad)], ORDERS_SCHEMA)

    clean, rejected = silver.clean_orders(raw)

    assert clean.count() == 0
    assert rejected.count() == 1
    assert "order_date" in rejected.first()["_reject_reason"]


def test_impossible_line_values_are_rejected(spark):
    raw = spark.createDataFrame([
        item(10248, 11, 14, 12, 0),
        item(10248, 12, 14, 0, 0),      # zero quantity
        item(10248, 13, 14, 5, 1.5),    # discount above 100%
    ], ITEMS_SCHEMA)

    clean, rejected = silver.clean_order_items(raw)

    assert clean.count() == 1
    assert rejected.count() == 2
    assert float(clean.first()["net_amount"]) == 168.0


def test_upsert_twice_does_not_duplicate_rows(spark, cfg):
    raw = spark.createDataFrame([
        item(10248, 11, 14, 12, 0),
        item(10248, 42, 9.8, 10, 0),
    ], ITEMS_SCHEMA)
    clean, _ = silver.clean_order_items(raw)
    path = cfg.table_path("silver", "order_items")

    silver.upsert(spark, clean, path, ["order_id", "product_id"])
    silver.upsert(spark, clean, path, ["order_id", "product_id"])

    stored = spark.read.format("delta").load(path)
    assert stored.count() == 2
    assert stored.select("order_id", "product_id").distinct().count() == 2


def test_upsert_updates_a_changed_row_in_place(spark, cfg):
    path = cfg.table_path("silver", "products")
    products_schema = PRODUCTS_SCHEMA
    base = dict(ProductID="1", ProductName="Chai", SupplierID="1", CategoryID="1",
                QuantityPerUnit="10 boxes", UnitPrice="18", UnitsInStock="39",
                UnitsOnOrder="0", ReorderLevel="10", Discontinued="0",
                _source_file="products.csv", _ingest_ts=datetime(2026, 1, 1), _batch_id="b1")
    first = spark.createDataFrame([Row(**base)], products_schema)
    silver.upsert(spark, silver.clean_products(first)[0], path, ["product_id"])

    base["UnitPrice"] = "21"
    base["_ingest_ts"] = datetime(2026, 2, 1)
    second = spark.createDataFrame([Row(**base)], products_schema)
    silver.upsert(spark, silver.clean_products(second)[0], path, ["product_id"])

    stored = spark.read.format("delta").load(path)
    assert stored.count() == 1
    assert float(stored.first()["unit_price"]) == 21.0


def test_quality_gate_fails_on_duplicate_keys(spark):
    raw = spark.createDataFrame([
        item(10248, 11, 14, 12, 0),
        item(10248, 11, 14, 12, 0),
    ], ITEMS_SCHEMA)
    clean, _ = silver.clean_order_items(raw)
    # Force the failure a broken merge would produce: the same key twice.
    duplicated = clean.union(clean)

    with pytest.raises(quality.DataQualityError) as error:
        quality.enforce([quality.unique_key(duplicated, ["order_id", "product_id"],
                                            "silver.order_items")])
    assert "unique key" in str(error.value)


def test_gold_monthly_reconciles_to_silver_lines(spark):
    orders_raw = spark.createDataFrame([
        order(10248, "32.38", datetime(2026, 1, 1)),
        Row(**{**order(10249, "11.61", datetime(2026, 1, 1)).asDict(), "OrderDate": "1996-08-05"}),
    ], ORDERS_SCHEMA)
    items_raw = spark.createDataFrame([
        item(10248, 11, 14, 12, 0),
        item(10249, 42, 9.8, 10, 0.05),
    ], ITEMS_SCHEMA)

    orders, _ = silver.clean_orders(orders_raw)
    items, _ = silver.clean_order_items(items_raw)
    monthly = gold.sales_by_month(orders, items)

    assert monthly.count() == 2
    gold_total = float(monthly.agg({"net_revenue": "sum"}).first()[0])
    silver_total = float(items.agg({"net_amount": "sum"}).first()[0])
    assert abs(gold_total - silver_total) < 0.01
