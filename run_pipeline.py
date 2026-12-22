#!/usr/bin/env python3
"""Run the Northwind lakehouse pipeline.

    python run_pipeline.py

Paths come from NORTHWIND_RAW_DIR and NORTHWIND_STORAGE_ROOT (see README).
"""
from __future__ import annotations

import argparse

from northwind.pipeline import run


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the Northwind medallion pipeline.")
    parser.add_argument("--run-id", default=None, help="label for this run (default: UTC timestamp)")
    parser.add_argument("--quiet", action="store_true", help="only print the summary line")
    args = parser.parse_args()
    summary = run(run_id=args.run_id, verbose=not args.quiet)
    if args.quiet:
        print(f"run {summary['run_id']}: {summary['counts']}")


if __name__ == "__main__":
    main()
