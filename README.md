# Northwind Lakehouse

A small batch data pipeline in PySpark and Delta Lake that turns the Northwind
sales extract into two reporting tables. It follows the medallion pattern
(bronze, silver, gold) and is safe to run twice: the second run changes nothing.

What is verified, and how: the pipeline runs locally, the seven tests pass, and
two consecutive runs leave all ten tables identical row for row. The Databricks
Free Edition notebook is also verified on serverless compute, with 20 of 20
quality checks passing and a second run leaving every table unchanged.

The dataset is the Northwind Traders sample database, 830 orders and 2,155 order
lines from July 1996 to May 1998.

## Pipeline at a glance

```
data/raw/*.csv
      |
      v
  BRONZE  orders, order_details, products, categories      (raw strings + ingest metadata)
      |
      v
  SILVER  orders, order_items, products, categories        (typed, deduplicated, validated)
      |         \
      |          -> _control/rejects   (rows that failed validation, with a reason)
      v
   GOLD   sales_by_month (partitioned by year), sales_by_product
```

Every write is a Delta write. Every run is recorded in `_control/run_history`.

## Repository layout

```
run_pipeline.py                  entry point: python run_pipeline.py
northwind/
  config.py                      paths and thresholds, all from environment variables
  session.py                     SparkSession: Databricks reuse (serverless-safe), local Delta setup
  schemas.py                     explicit schemas for the raw files
  bronze.py                      load the extract as-is
  silver.py                      clean, type, deduplicate, merge
  gold.py                        the two aggregates
  quality.py                     the checks and the exception that stops a bad run
  audit.py                       run history, used by the row-count guard
  pipeline.py                    orchestration: bronze -> checks -> silver -> checks -> gold
data/raw/                        the four CSVs the pipeline reads
data/SOURCE.md                   where the data came from, and how to regenerate it
scripts/extract_northwind_csvs.py  builds the CSVs from the original SQL Server script
scripts/verify_idempotency.py      runs the pipeline twice and proves nothing duplicated
tests/test_pipeline.py           7 tests: dedupe, rejects, merge, quality gate, reconciliation
notebooks/databricks_free_edition.py  the same pipeline as a Databricks notebook
```

## The data

Northwind ships as a SQL Server install script, not as CSV files. `data/SOURCE.md`
records the provenance and `scripts/extract_northwind_csvs.py` regenerates the
files from Microsoft's `instnwnd.sql`, so the CSVs in the repo can be audited
instead of taken on trust. Row counts and revenue totals are documented there and
match the published Northwind figures.

The pipeline reads four tables: orders, order details, products, categories.

## Layer design, and why

**Bronze keeps everything as a string.** It is a faithful copy of the extract,
so a new column, a stray character or a bad date cannot fail the load. The only
additions are `_source_file`, `_ingest_ts` and `_batch_id`, which make every row
traceable to the file and run that produced it. Bronze is written with an
overwrite, which is the correct operation for a snapshot: the table ends up
holding exactly what the extract holds. An empty source file raises an error
instead of replacing a good table with nothing.

**Silver is where data becomes usable.** It types the columns, trims text (an
untrimmed key silently breaks joins), and keeps one row per business key. When
the same order arrives twice, the most recently ingested version wins. Rows that
cannot be typed or that break a business rule are not dropped: they go to
`_control/rejects` with a reason, so a bad feed is visible instead of quiet.

Silver also carries the small derived columns the aggregates need: `order_year`,
`order_month_start`, `days_to_ship`, `is_shipped`, and per line `gross_amount`,
`discount_amount`, `net_amount`. Line amounts keep full precision so totals
reconcile exactly; rounding to cents happens once, in gold.

**Gold is a pure recompute.** `sales_by_month` has one row per month with order
count, units, gross revenue, discount, net revenue and average order value.
`sales_by_product` has one row per product with category, units, order count, net
revenue, share of total revenue and rank inside its category. Neither table holds
state of its own, so a full rebuild is the simplest correct thing to do.

## Idempotency

This is the part of the project worth reading the code for.

| layer | write | why it is safe to rerun |
| --- | --- | --- |
| bronze | overwrite | it is a snapshot of the source files; same files, same table |
| silver | `MERGE` on the business key | matched rows are updated, new keys inserted, keys that disappeared upstream deleted. Nothing is ever appended twice |
| gold | overwrite with `partitionOverwriteMode=dynamic` | the monthly table is partitioned by year, so a rerun replaces only the partitions it recomputed |
| gold | full overwrite | the product table is small; a full replace is the simplest correct write |

The merge is the interesting one:

```python
(DeltaTable.forPath(spark, path).alias("target")
 .merge(df.alias("source"), "target.order_id = source.order_id")
 .whenMatchedUpdateAll()
 .whenNotMatchedInsertAll()
 .whenNotMatchedBySourceDelete()
 .execute())
```

`whenNotMatchedBySourceDelete` matters because the source is a full extract: if a
key is gone upstream, keeping it in silver would make the two drift apart.

**Proof, not assertion.** `scripts/verify_idempotency.py` runs the pipeline
twice and compares every table on row count and on a checksum over the business
columns. Actual output:

```
table                       run 1 rows  run 2 rows  same rows  same data
------------------------------------------------------------------------
bronze.orders                      830         830       True       True
bronze.order_details             2,155       2,155       True       True
bronze.products                     77          77       True       True
bronze.categories                    8           8       True       True
silver.orders                      830         830       True       True
silver.order_items               2,155       2,155       True       True
silver.products                     77          77       True       True
silver.categories                    8           8       True       True
gold.sales_by_month                 23          23       True       True
gold.sales_by_product               77          77       True       True
------------------------------------------------------------------------
Idempotent: all 10 tables identical after a second run.
```

## Data quality

Twenty checks run between the layers, in `northwind/quality.py`. The run stops
before writing if a critical one fails, so bad data cannot reach a table someone
reads.

- Unique business keys in every silver table and in both gold tables. A duplicate
  key here is what a broken merge looks like.
- No nulls in join keys. A null `order_id` would quietly drop revenue out of gold.
- Referential integrity: every order line must point at an order and a product
  that exist.
- Values in range: discount between 0 and 1, no negative line amounts.
- Nothing lost between layers: silver must hold exactly the distinct keys bronze
  held.
- Row-count guard: a table may not shrink by more than 10% against its last
  successful run. The baseline comes from `_control/run_history`.
- Rejected rows may not exceed 2% of a table, so a mostly broken feed fails
  instead of half-loading.
- Reconciliation: gold net revenue must equal silver net revenue, allowing half a
  cent of rounding per row.

A failed check raises `DataQualityError` with the table, the check and the
observed value:

```
Data quality checks failed:
  - [gold.sales_by_product] net revenue reconciles to silver: observed=1,265,793.11 expected=1,265,793.04 (+/- 0.05)
```

That error is real output from an earlier build of this pipeline, when each gold
row was rounded before summing. The check caught a 7 cent drift, and the fix was
to widen the tolerance to what per-row rounding can actually cause.

## Run it locally

Requirements: Python 3.10+, Java 11+.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python run_pipeline.py
```

The first run downloads the Delta jars through Ivy, so it needs network access
once. Tables are written under `./lakehouse` by default.

Useful commands:

```bash
python run_pipeline.py --quiet                    # one summary line
python scripts/verify_idempotency.py              # run twice, compare every table
python -m pytest tests -q                         # 7 tests
```

Configuration, all optional, all environment variables:

| variable | default | meaning |
| --- | --- | --- |
| `NORTHWIND_RAW_DIR` | `./data/raw` | where the CSV extract lives |
| `NORTHWIND_STORAGE_ROOT` | `./lakehouse` | where Delta tables are written |
| `NORTHWIND_SPARK_MASTER` | `local[*]` | Spark master for local runs |
| `NORTHWIND_SHUFFLE_PARTITIONS` | `8` | shuffle partitions |
| `NORTHWIND_MAX_ROW_DROP_RATIO` | `0.10` | tolerated shrink against the last run |
| `NORTHWIND_MAX_REJECT_RATIO` | `0.02` | tolerated share of rejected rows |

## Run it on Databricks Free Edition

**Status: verified on Databricks Free Edition serverless compute.** The notebook ran twice.

The first completed run produced:

- Bronze: 830 orders, 2,155 order_details, 77 products, 8 categories
- Silver: 830 orders, 2,155 order_items, 77 products, 8 categories
- Gold: 23 `sales_by_month` rows and 77 `sales_by_product` rows
- Quality: 20 of 20 checks passed; net revenue was 1,265,793.04

The second run left every table unchanged. Delta history for `silver/orders` shows a version-0 `WRITE` followed by a version-1 `MERGE`; both versions contain 830 rows, confirming the rerun did not duplicate orders.

### Serverless write mode

On the first Free Edition run, serverless compute rejected `errorifexists` while `silver.py` created the `_control/rejects` table and `audit.py` created the `_control/run_history` table. The fix uses `overwrite` only on those tables' create branches, which run only when the table does not exist; existing silver data still follows the unchanged Delta `MERGE` path.

Free Edition runs on serverless compute, which already includes Delta. Do not
`pip install pyspark` or `delta-spark` there; the code detects Databricks and
reuses the session the platform gives it.

Serverless is Spark Connect only, which changes three things, and the code
handles all three:

- **No `SparkContext`.** `session.py` checks for one before setting the log
  level, so the same factory works on a local session and on serverless.
- **Only a short list of Spark confs may be set, and an unsupported one fails the
  run.** Gold's dynamic partition overwrite is passed as a writer option in
  `gold.write_monthly` instead of as a session conf, so the rerun behaviour is
  the same on both.
- **ANSI mode is on by default.** The session turns it off on serverless, so a
  value that cannot be cast becomes `NULL` and the row goes to `_control/rejects`
  rather than failing the run, exactly as it does locally.

1. Create a Free Edition workspace and sign in.
2. Import this repo as a Git folder: Workspace, Create, Git folder, paste the
   repository URL.
3. Create a volume for the data and the tables: Catalog, your schema, Create
   volume. Note the path, it looks like `/Volumes/workspace/default/northwind`.
4. Open `notebooks/databricks_free_edition.py` and, before running all, set
   `REPO` to the workspace path of the Git folder and `VOLUME_ROOT` to the
   volume path.
5. Run all. The first cell copies the four CSVs out of `data/raw` in the Git
   folder into `<VOLUME_ROOT>/raw`, because Spark on serverless reads data through
   Unity Catalog, not from workspace files; the Git folder path is used for
   Python imports only. The notebook then runs the pipeline, queries the gold
   tables, and shows Delta time travel over the silver table.

Everything the pipeline writes goes under the volume, so a rerun of the notebook
is still safe to repeat.

## What the output looks like

From the run that produced this README:

- 830 orders, 2,155 order lines, 77 products, 8 categories
- 23 months, July 1996 to May 1998
- 51,317 units sold, 1,354,458.59 gross, 1,265,793.04 net after discount
- 20 of 20 checks passed

`sales_by_month` rows look like this:

| order_year | order_month_start | orders_count | units_sold | gross_revenue | net_revenue | avg_order_value |
| --- | --- | --- | --- | --- | --- | --- |
| 1996 | 1996-07-01 | 22 | 1,462 | 30,192.10 | 27,861.90 | 1,266.45 |
| 1996 | 1996-08-01 | 25 | 1,322 | 26,609.40 | 25,485.28 | 1,019.41 |

The top product by net revenue is Côte de Blaye (Beverages): 623 units across 24
orders, 141,396.74 net, 11.17% of total revenue.

## Tests

`python -m pytest tests -q` runs 7 tests against a local Spark session:

- a duplicated order keeps the latest ingested version
- an unparseable order date is rejected with a reason, not dropped silently
- zero quantity and a discount above 100% are rejected
- upserting the same frame twice leaves the row count unchanged
- upserting a changed row updates it in place
- the quality gate raises on duplicate keys
- gold monthly revenue reconciles to silver line totals

## What I would do next

- **Orchestrate it.** The entry point is a plain function, so wrapping it in a
  Databricks Workflow, an Airflow DAG or Dagster is a small change. Tasks would be
  bronze, silver and gold, with the quality gate as a task that can fail the run.
- **Track product changes over time.** Products change price and get discontinued.
  A type 2 dimension on `product_id` with `valid_from` and `valid_to` would let
  the product table show the price that was true when the order was placed.
- **Add a proper test for the merge.** The current tests cover the merge on small
  frames. A property-based test that generates random batches and asserts the
  table always equals the source would cover more.
- **Move the checks into a framework.** Twenty hand-written checks are fine at this
  size. At fifty tables they belong in something like Great Expectations or dbt
  tests, with results written to a table that a dashboard reads.
- **Handle late and incremental data.** Right now every run is a full extract.
  With an incremental feed, the pipeline needs a watermark column and the merge
  condition becomes `source.updated_at > target.updated_at`.
- **Govern it.** On Databricks, Unity Catalog gives column-level lineage and
  grants per table, which matters once more than one team reads gold.

## Limitations

- Batch only. There is no streaming ingestion.
- The extract is small enough for a single node. Nothing here has been run at a
  size where partition tuning and skew would matter.
- No CI pipeline. The tests run locally with `pytest`.
- Deletes are handled by `whenNotMatchedBySourceDelete`, which assumes each run
  receives the full extract. With an incremental feed that line would delete rows
  that simply were not in the batch.
