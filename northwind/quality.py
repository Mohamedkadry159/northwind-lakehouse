"""Data quality checks.

Each check is a function that inspects a DataFrame and returns a CheckResult.
The pipeline collects the results and calls enforce(), which raises
DataQualityError if any critical check failed. Nothing is written to the next
layer after a failed check, so bad data cannot reach gold silently.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable, List, Optional, Sequence

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


class DataQualityError(RuntimeError):
    """Raised when a critical data quality check fails."""

    def __init__(self, failures: List["CheckResult"]):
        self.failures = failures
        lines = [f"  - [{f.table}] {f.name}: {f.detail}" for f in failures]
        super().__init__("Data quality checks failed:\n" + "\n".join(lines))


@dataclass
class CheckResult:
    name: str
    table: str
    passed: bool
    observed: object
    expected: str
    critical: bool = True

    @property
    def detail(self) -> str:
        return f"observed={self.observed} expected={self.expected}"

    def as_row(self) -> str:
        status = "PASS" if self.passed else ("FAIL" if self.critical else "WARN")
        return f"{status:<5} {self.table:<22} {self.name:<34} {self.detail}"


def _result(name, table, observed, ok, expected, critical=True) -> CheckResult:
    return CheckResult(name=name, table=table, passed=bool(ok), observed=observed,
                       expected=expected, critical=critical)


def unique_key(df: DataFrame, key_cols: Sequence[str], table: str) -> CheckResult:
    """No two rows may share a key: catches a merge that inserted instead of updated."""
    duplicates = df.groupBy(*key_cols).count().filter(F.col("count") > 1).count()
    return _result(f"unique key {','.join(key_cols)}", table, duplicates, duplicates == 0, "0 duplicate keys")


def no_nulls(df: DataFrame, cols: Sequence[str], table: str) -> CheckResult:
    condition = None
    for col in cols:
        expr = F.col(col).isNull()
        condition = expr if condition is None else condition | expr
    null_rows = df.filter(condition).count()
    return _result(f"no nulls in {','.join(cols)}", table, null_rows, null_rows == 0, "0 null rows")


def non_negative(df: DataFrame, col: str, table: str) -> CheckResult:
    negative = df.filter(F.col(col) < 0).count()
    return _result(f"{col} >= 0", table, negative, negative == 0, "0 negative rows")


def within_range(df: DataFrame, col: str, low: float, high: float, table: str) -> CheckResult:
    out_of_range = df.filter((F.col(col) < low) | (F.col(col) > high)).count()
    return _result(f"{col} in [{low}, {high}]", table, out_of_range, out_of_range == 0,
                   "0 rows out of range")


def referential_integrity(child: DataFrame, parent: DataFrame, child_col: str, parent_col: str,
                          table: str) -> CheckResult:
    """Every child key must exist in the parent: orphan rows are a broken join waiting to happen."""
    orphans = (child.join(parent.select(F.col(parent_col).alias("_pk")),
                          F.col(child_col) == F.col("_pk"), "left_anti").count())
    return _result(f"{child_col} exists in {parent_col}", table, orphans, orphans == 0, "0 orphan rows")


def row_count_at_least(df: DataFrame, minimum: int, table: str) -> CheckResult:
    rows = df.count()
    return _result("row count >= expected minimum", table, rows, rows >= minimum, f">= {minimum}")


def row_drop_within(previous: Optional[int], current: int, max_drop_ratio: float,
                    table: str, name: str = "row count vs previous run") -> CheckResult:
    """Fail when a table loses more rows than expected since the last successful run."""
    if previous is None:
        return _result(name, table, current, True, "no previous run to compare")
    floor = previous * (1 - max_drop_ratio)
    return _result(name, table, current, current >= floor,
                   f">= {floor:.0f} (baseline {previous})")


def reject_ratio(rejects: int, accepted: int, max_ratio: float, table: str) -> CheckResult:
    total = rejects + accepted
    ratio = (rejects / total) if total else 0.0
    return _result("rejected rows share", table, f"{ratio:.2%}", ratio <= max_ratio,
                   f"<= {max_ratio:.0%}")


def totals_match(actual: Optional[float], expected: Optional[float], tolerance: float,
                 name: str, table: str) -> CheckResult:
    """Reconcile a total across layers, e.g. gold revenue against silver revenue."""
    a = float(actual or 0)
    e = float(expected or 0)
    diff = abs(a - e)
    return _result(name, table, f"{a:,.2f}", diff <= tolerance, f"{e:,.2f} (+/- {tolerance})")


def enforce(results: Iterable[CheckResult]) -> List[CheckResult]:
    results = list(results)
    failures = [r for r in results if not r.passed and r.critical]
    if failures:
        raise DataQualityError(failures)
    return results


def report(results: Iterable[CheckResult]) -> None:
    for result in results:
        print(result.as_row())
