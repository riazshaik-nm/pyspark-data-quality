"""Built-in data quality check implementations."""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass
class CheckResult:
    table: str
    check_type: str
    column: Optional[str]
    passed: bool
    message: str
    details: Dict[str, Any] = field(default_factory=dict)

    @property
    def status(self) -> str:
        return "PASS" if self.passed else "FAIL"


CheckFn = Callable[..., CheckResult]
REGISTRY: Dict[str, CheckFn] = {}


def register(name: str):
    """Decorator to register a check function by name."""
    def wrapper(fn: CheckFn) -> CheckFn:
        REGISTRY[name] = fn
        return fn
    return wrapper


def run_check(
    df: DataFrame,
    table_name: str,
    check_def: Dict[str, Any],
    ref_dataframes: Optional[Dict[str, DataFrame]] = None,
) -> CheckResult:
    """Dispatch a single check definition to the right handler."""
    check_type = check_def.get("type", "unknown")
    fn = REGISTRY.get(check_type)
    if fn is None:
        return CheckResult(
            table=table_name,
            check_type=check_type,
            column=None,
            passed=False,
            message=f"Unknown check type: '{check_type}'",
        )
    try:
        return fn(
            df=df,
            table_name=table_name,
            check_def=check_def,
            ref_dataframes=ref_dataframes or {},
        )
    except Exception as exc:
        return CheckResult(
            table=table_name,
            check_type=check_type,
            column=check_def.get("column"),
            passed=False,
            message=f"Check raised an error: {exc}",
        )


# ---------------------------------------------------------------------------
# Check implementations
# ---------------------------------------------------------------------------

@register("not_null")
def check_not_null(df, table_name, check_def, **_) -> CheckResult:
    columns = check_def.get("columns") or [check_def["column"]]
    failures = {}
    for col in columns:
        null_count = df.filter(F.col(col).isNull()).count()
        if null_count > 0:
            failures[col] = null_count

    passed = len(failures) == 0
    if passed:
        msg = f"not_null passed for {columns}"
    else:
        msg = f"not_null failed — nulls found: {failures}"

    return CheckResult(
        table=table_name,
        check_type="not_null",
        column=", ".join(columns),
        passed=passed,
        message=msg,
        details={"null_counts": failures},
    )


@register("unique")
def check_unique(df, table_name, check_def, **_) -> CheckResult:
    col = check_def["column"]
    total = df.count()
    distinct = df.select(col).distinct().count()
    duplicates = total - distinct
    passed = duplicates == 0

    return CheckResult(
        table=table_name,
        check_type="unique",
        column=col,
        passed=passed,
        message=f"unique {'passed' if passed else 'failed'} — {duplicates} duplicates"
        if not passed else f"unique passed for '{col}'",
        details={"total_rows": total, "distinct": distinct, "duplicates": duplicates},
    )


@register("accepted_values")
def check_accepted_values(df, table_name, check_def, **_) -> CheckResult:
    col = check_def["column"]
    allowed = set(check_def["values"])
    actual = {row[col] for row in df.select(col).distinct().collect() if row[col] is not None}
    unexpected = actual - allowed
    passed = len(unexpected) == 0

    return CheckResult(
        table=table_name,
        check_type="accepted_values",
        column=col,
        passed=passed,
        message=f"accepted_values {'passed' if passed else 'failed'} — unexpected: {unexpected}"
        if not passed else f"accepted_values passed for '{col}'",
        details={"allowed": list(allowed), "unexpected": list(unexpected)},
    )


@register("min_value")
def check_min_value(df, table_name, check_def, **_) -> CheckResult:
    col = check_def["column"]
    threshold = check_def["value"]
    actual_min = df.agg(F.min(col)).collect()[0][0]
    passed = actual_min is not None and actual_min >= threshold

    return CheckResult(
        table=table_name,
        check_type="min_value",
        column=col,
        passed=passed,
        message=f"min_value {'passed' if passed else 'failed'} — min={actual_min}, threshold={threshold}",
        details={"actual_min": actual_min, "threshold": threshold},
    )


@register("max_value")
def check_max_value(df, table_name, check_def, **_) -> CheckResult:
    col = check_def["column"]
    threshold = check_def["value"]
    actual_max = df.agg(F.max(col)).collect()[0][0]
    passed = actual_max is not None and actual_max <= threshold

    return CheckResult(
        table=table_name,
        check_type="max_value",
        column=col,
        passed=passed,
        message=f"max_value {'passed' if passed else 'failed'} — max={actual_max}, threshold={threshold}",
        details={"actual_max": actual_max, "threshold": threshold},
    )


@register("row_count")
def check_row_count(df, table_name, check_def, **_) -> CheckResult:
    count = df.count()
    min_rows = check_def.get("min", 0)
    max_rows = check_def.get("max", float("inf"))
    passed = min_rows <= count <= max_rows

    return CheckResult(
        table=table_name,
        check_type="row_count",
        column=None,
        passed=passed,
        message=f"row_count {'passed' if passed else 'failed'} — count={count}, expected=[{min_rows}, {max_rows}]",
        details={"count": count, "min": min_rows, "max": max_rows},
    )


@register("regex_match")
def check_regex_match(df, table_name, check_def, **_) -> CheckResult:
    col = check_def["column"]
    pattern = check_def["pattern"]
    non_null_df = df.filter(F.col(col).isNotNull())
    total = non_null_df.count()
    matching = non_null_df.filter(F.col(col).rlike(pattern)).count()
    failures = total - matching
    passed = failures == 0

    return CheckResult(
        table=table_name,
        check_type="regex_match",
        column=col,
        passed=passed,
        message=f"regex_match {'passed' if passed else 'failed'} — {failures}/{total} rows don't match '{pattern}'",
        details={"total": total, "matching": matching, "failures": failures, "pattern": pattern},
    )


@register("freshness")
def check_freshness(df, table_name, check_def, **_) -> CheckResult:
    col = check_def["column"]
    max_hours = check_def["max_hours"]
    latest = df.agg(F.max(col)).collect()[0][0]

    if latest is None:
        return CheckResult(
            table=table_name, check_type="freshness", column=col,
            passed=False, message="freshness failed — column is entirely null",
        )

    if hasattr(latest, "timestamp"):
        latest_dt = latest
    else:
        latest_dt = datetime.fromisoformat(str(latest))

    now = datetime.now(timezone.utc)
    if latest_dt.tzinfo is None:
        latest_dt = latest_dt.replace(tzinfo=timezone.utc)

    age_hours = (now - latest_dt).total_seconds() / 3600
    passed = age_hours <= max_hours

    return CheckResult(
        table=table_name,
        check_type="freshness",
        column=col,
        passed=passed,
        message=f"freshness {'passed' if passed else 'failed'} — age={age_hours:.1f}h, max={max_hours}h",
        details={"latest": str(latest_dt), "age_hours": round(age_hours, 2), "max_hours": max_hours},
    )


@register("referential_integrity")
def check_referential_integrity(df, table_name, check_def, ref_dataframes, **_) -> CheckResult:
    col = check_def["column"]
    ref_table = check_def["reference_table"]
    ref_col = check_def.get("reference_column", col)

    ref_df = ref_dataframes.get(ref_table)
    if ref_df is None:
        return CheckResult(
            table=table_name, check_type="referential_integrity", column=col,
            passed=False, message=f"Reference table '{ref_table}' not registered",
        )

    source_keys = df.select(col).distinct()
    ref_keys = ref_df.select(F.col(ref_col).alias(col)).distinct()
    orphans = source_keys.subtract(ref_keys).count()
    passed = orphans == 0

    return CheckResult(
        table=table_name,
        check_type="referential_integrity",
        column=col,
        passed=passed,
        message=f"referential_integrity {'passed' if passed else 'failed'} — {orphans} orphan keys",
        details={"orphan_count": orphans, "reference_table": ref_table, "reference_column": ref_col},
    )


@register("distributional_drift")
def check_distributional_drift(df, table_name, check_def, **_) -> CheckResult:
    col = check_def["column"]
    expected_mean = check_def.get("expected_mean")
    expected_stddev = check_def.get("expected_stddev")
    tolerance = check_def.get("tolerance", 0.2)

    stats = df.agg(
        F.mean(col).alias("mean"),
        F.stddev(col).alias("stddev"),
    ).collect()[0]

    actual_mean = stats["mean"]
    actual_stddev = stats["stddev"]
    issues = []

    if expected_mean is not None and actual_mean is not None:
        if abs(expected_mean) > 1e-9:
            drift = abs(actual_mean - expected_mean) / abs(expected_mean)
        else:
            drift = abs(actual_mean - expected_mean)
        if drift > tolerance:
            issues.append(f"mean drift {drift:.2%} exceeds {tolerance:.0%}")

    if expected_stddev is not None and actual_stddev is not None:
        if abs(expected_stddev) > 1e-9:
            drift = abs(actual_stddev - expected_stddev) / abs(expected_stddev)
        else:
            drift = abs(actual_stddev - expected_stddev)
        if drift > tolerance:
            issues.append(f"stddev drift {drift:.2%} exceeds {tolerance:.0%}")

    passed = len(issues) == 0
    return CheckResult(
        table=table_name,
        check_type="distributional_drift",
        column=col,
        passed=passed,
        message=f"distributional_drift {'passed' if passed else 'failed'} — {'; '.join(issues) if issues else 'within tolerance'}",
        details={
            "actual_mean": actual_mean,
            "actual_stddev": actual_stddev,
            "expected_mean": expected_mean,
            "expected_stddev": expected_stddev,
            "tolerance": tolerance,
        },
    )
