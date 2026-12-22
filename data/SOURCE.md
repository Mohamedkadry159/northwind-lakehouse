# Source data

The CSV files in `data/raw` are the Northwind Traders sample database, the same
data the SQL analysis project queries. Northwind ships as a SQL Server install
script rather than as CSVs, so the files here were extracted from it:

- Source script: `instnwnd.sql` from Microsoft's `sql-server-samples` repository
  (https://github.com/microsoft/sql-server-samples/tree/master/samples/databases/northwind-pubs)
- Extraction: `scripts/extract_northwind_csvs.py`, kept in the repo so the CSVs
  can be regenerated and audited rather than trusted as opaque files.

What the extractor does:

- parses the `INSERT` statements in the script (string escaping, `N'...'`
  literals, `NULL`, binary columns) and writes one CSV per table;
- drops binary columns (`Categories.Picture`, `Employees.Photo`);
- converts `M/D/YYYY` dates to ISO `YYYY-MM-DD`;
- can produce all eight Northwind tables; the four the pipeline reads are the
  ones committed here (orders, order_details, products, categories).

Row counts, as committed:

| file | rows |
| --- | --- |
| orders.csv | 830 |
| order_details.csv | 2,155 |
| products.csv | 77 |
| categories.csv | 8 |

Sanity check against the published dataset: order lines total 51,317 units,
gross 1,354,458.59 and net 1,265,793.04 after discount, which matches the
Northwind figures the SQL project reports.
