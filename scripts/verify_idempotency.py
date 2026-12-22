#!/usr/bin/env python3
"""Prove the pipeline is idempotent.

Runs the pipeline, then compares every table on row count and on a checksum of
the business columns. Ingest metadata (_ingest_ts, _batch_id, _source_file) is
excluded on purpose: those are supposed to change between runs, the data is not.

    python scripts/verify_idempotency.py                  # run twice, compare
    python scripts/verify_idempotency.py --snapshot s.json  # run once, save state
    python scripts/verify_idempotency.py --compare s.json   # run again, compare

The two-step form is what CI uses: snapshot the tables after a run, rebuild from
scratch or reload, then compare. Exits non-zero if any table changed.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pyspark.sql import DataFrame, functions as F  # noqa: E402

from northwind.config import Config  # noqa: E402
from northwind.pipeline import run  # noqa: E402
from northwind.session import get_spark  # noqa: E402

TABLES = [
    ("bronze", "orders"), ("bronze", "order_details"),
    ("bronze", "products"), ("bronze", "categories"),
    ("silver", "orders"), ("silver", "order_items"),
    ("silver", "products"), ("silver", "categories"),
    ("gold", "sales_by_month"), ("gold", "sales_by_product"),
]


def fingerprint(df: DataFrame):
    """Row count plus an order-independent checksum of the business columns."""
    cols = [c for c in df.columns if not c.startswith("_")]
    checksum = F.sum(F.crc32(F.concat_ws(
        "|", *[F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in cols])))
    row = df.agg(F.count(F.lit(1)).alias("rows"), checksum.alias("checksum")).first()
    return int(row["rows"]), int(row["checksum"])


def snapshot(spark, cfg) -> dict:
    state = {}
    for layer, name in TABLES:
        df = spark.read.format("delta").load(cfg.table_path(layer, name))
        rows, checksum = fingerprint(df)
        state[f"{layer}.{name}"] = {"rows": rows, "checksum": checksum}
    return state


def compare(first: dict, second: dict) -> bool:
    print(f"{'table':<26}{'run 1 rows':>12}{'run 2 rows':>12}{'same rows':>11}{'same data':>11}")
    print("-" * 72)
    failures = []
    for table, before in first.items():
        after = second.get(table, {})
        same_rows = before["rows"] == after.get("rows")
        same_data = before["checksum"] == after.get("checksum")
        if not (same_rows and same_data):
            failures.append(table)
        print(f"{table:<26}{before['rows']:>12,}{after.get('rows', -1):>12,}"
              f"{str(same_rows):>11}{str(same_data):>11}")
    print("-" * 72)
    if failures:
        print(f"NOT IDEMPOTENT: {', '.join(failures)}")
        return False
    print(f"Idempotent: all {len(first)} tables identical after a second run.")
    return True


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--snapshot", metavar="FILE", help="run once and save the table state")
    parser.add_argument("--compare", metavar="FILE", help="run once and compare with a saved state")
    args = parser.parse_args()

    cfg = Config.from_env()
    spark = get_spark(cfg)

    if args.snapshot:
        run(spark=spark, cfg=cfg, run_id="idempotency-snapshot")
        state = snapshot(spark, cfg)
        Path(args.snapshot).write_text(json.dumps(state, indent=2))
        print(f"\nsaved table state to {args.snapshot}")
        return 0

    if args.compare:
        run(spark=spark, cfg=cfg, run_id="idempotency-compare")
        first = json.loads(Path(args.compare).read_text())
        return 0 if compare(first, snapshot(spark, cfg)) else 1

    print("=" * 72)
    print("run 1")
    print("=" * 72)
    run(spark=spark, cfg=cfg, run_id="idempotency-run-1")
    first = snapshot(spark, cfg)

    print()
    print("=" * 72)
    print("run 2")
    print("=" * 72)
    run(spark=spark, cfg=cfg, run_id="idempotency-run-2")
    return 0 if compare(first, snapshot(spark, cfg)) else 1


if __name__ == "__main__":
    raise SystemExit(main())
