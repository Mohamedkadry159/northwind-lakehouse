#!/usr/bin/env python3
"""Extract Northwind tables from Microsoft's instnwnd.sql into CSV files.

Source: https://github.com/microsoft/sql-server-samples/blob/master/samples/databases/northwind-pubs/instnwnd.sql
Binary columns (Categories.Picture, Employees.Photo) are dropped.
Dates are normalised from M/D/YYYY to ISO YYYY-MM-DD.
"""
import csv
import datetime as dt
import os
import re
import sys

SQL_PATH = sys.argv[1] if len(sys.argv) > 1 else "instnwnd.sql"
OUT_DIR = sys.argv[2] if len(sys.argv) > 2 else "csv"

# Columns we want per table, in output order.
WANTED = {
    "Orders": ["OrderID", "CustomerID", "EmployeeID", "OrderDate", "RequiredDate",
               "ShippedDate", "ShipVia", "Freight", "ShipName", "ShipAddress",
               "ShipCity", "ShipRegion", "ShipPostalCode", "ShipCountry"],
    "Order Details": ["OrderID", "ProductID", "UnitPrice", "Quantity", "Discount"],
    "Products": ["ProductID", "ProductName", "SupplierID", "CategoryID", "QuantityPerUnit",
                 "UnitPrice", "UnitsInStock", "UnitsOnOrder", "ReorderLevel", "Discontinued"],
    "Categories": ["CategoryID", "CategoryName", "Description"],
    "Customers": ["CustomerID", "CompanyName", "ContactName", "ContactTitle", "Address",
                  "City", "Region", "PostalCode", "Country", "Phone", "Fax"],
    "Employees": ["EmployeeID", "LastName", "FirstName", "Title", "TitleOfCourtesy",
                  "BirthDate", "HireDate", "Address", "City", "Region", "PostalCode",
                  "Country", "HomePhone", "Extension", "Notes", "ReportsTo"],
    "Suppliers": ["SupplierID", "CompanyName", "ContactName", "ContactTitle", "Address",
                  "City", "Region", "PostalCode", "Country", "Phone", "Fax", "HomePage"],
    "Shippers": ["ShipperID", "CompanyName", "Phone"],
}
DATE_COLS = {"OrderDate", "RequiredDate", "ShippedDate", "BirthDate", "HireDate"}

INSERT_RE = re.compile(r'\bINSERT\s+(?:INTO\s+)?(?:"([^"]+)"|\[([^\]]+)\])\s*', re.I)


def split_values(text, start):
    """Parse one or more parenthesised tuples starting at `start`. Returns (rows, end_index)."""
    rows = []
    i = start
    n = len(text)
    while True:
        while i < n and text[i] in " \t\r\n,":
            i += 1
        if i >= n or text[i] != "(":
            return rows, i
        i += 1
        row = []
        cur = []
        in_str = False
        while i < n:
            c = text[i]
            if in_str:
                if c == "'":
                    if i + 1 < n and text[i + 1] == "'":
                        cur.append("'")
                        i += 2
                        continue
                    in_str = False
                    i += 1
                    continue
                cur.append(c)
                i += 1
                continue
            if c in "Nn" and not "".join(cur).strip() and i + 1 < n and text[i + 1] == "'":
                i += 1  # drop the N prefix on N'...' literals
                continue
            if c == "'":
                in_str = True
                i += 1
                continue
            if c == ",":
                row.append("".join(cur).strip())
                cur = []
                i += 1
                continue
            if c == ")":
                row.append("".join(cur).strip())
                i += 1
                rows.append(row)
                break
            cur.append(c)
            i += 1
        else:
            return rows, i


def clean(value, is_date):
    if value is None:
        return ""
    if value.upper() == "NULL":
        return ""
    if value.lower().startswith("0x"):
        return ""
    if is_date and value:
        for fmt in ("%m/%d/%Y", "%Y-%m-%d", "%m/%d/%y"):
            try:
                return dt.datetime.strptime(value, fmt).date().isoformat()
            except ValueError:
                continue
        return value
    return value


def main():
    with open(SQL_PATH, encoding="utf-8", errors="replace") as fh:
        sql = fh.read()

    out = {t: [] for t in WANTED}
    pos = 0
    while True:
        m = INSERT_RE.search(sql, pos)
        if not m:
            break
        table = m.group(1) or m.group(2)
        table = table.replace("dbo.", "")
        if table not in WANTED:
            pos = m.end()
            continue
        # optional explicit column list right after the table name
        i = m.end()
        cols = None
        if i < len(sql) and sql[i] == "(":
            end = sql.find(")", i)
            cols = [c.strip().strip('"[]') for c in sql[i + 1:end].split(",")]
            i = end + 1
        vm = re.compile(r"\s*VALUES\s*", re.I).match(sql, i)
        if not vm:
            pos = m.end()
            continue
        rows, end = split_values(sql, vm.end())
        cols = cols or WANTED[table]
        for raw in rows:
            if len(raw) != len(cols):
                continue
            record = dict(zip(cols, raw))
            wanted = WANTED[table]
            if any(c not in record for c in wanted):
                continue
            out[table].append([clean(record[c], c in DATE_COLS) for c in wanted])
        pos = end

    os.makedirs(OUT_DIR, exist_ok=True)
    for table, rows in out.items():
        fname = table.lower().replace(" ", "_") + ".csv"
        path = os.path.join(OUT_DIR, fname)
        with open(path, "w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            w.writerow(WANTED[table])
            w.writerows(rows)
        print(f"{fname}: {len(rows)} rows")


if __name__ == "__main__":
    main()
