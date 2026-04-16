"""Core validation engine — loads YAML rules and orchestrates checks."""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Union

import yaml
from pyspark.sql import DataFrame

from pyspark_dq.checks import REGISTRY, run_check
from pyspark_dq.report import ValidationReport, CheckResult


class Validator:
    """Runs data quality checks defined in a YAML config against DataFrames."""

    def __init__(
        self,
        rules: Union[str, Path, Dict[str, Any]],
        dataframes: Optional[Dict[str, DataFrame]] = None,
    ) -> None:
        if isinstance(rules, (str, Path)):
            self._config = self._load_yaml(rules)
        else:
            self._config = rules
        self._dataframes = dataframes or {}

    @staticmethod
    def _load_yaml(path: Union[str, Path]) -> Dict[str, Any]:
        with open(path, "r") as fh:
            return yaml.safe_load(fh)

    def add_dataframe(self, name: str, df: DataFrame) -> "Validator":
        """Register a DataFrame by name so YAML rules can reference it."""
        self._dataframes[name] = df
        return self

    def run(self) -> ValidationReport:
        """Execute every check in the config and return a report."""
        results: List[CheckResult] = []
        start = time.time()

        for table_block in self._config.get("validations", []):
            table_name = table_block.get("table", "unknown")
            df = self._dataframes.get(table_name)
            if df is None:
                results.append(
                    CheckResult(
                        table=table_name,
                        check_type="setup",
                        column=None,
                        passed=False,
                        message=f"DataFrame '{table_name}' not registered",
                        details={},
                    )
                )
                continue

            ref_dfs = {
                k: v for k, v in self._dataframes.items() if k != table_name
            }

            for check_def in table_block.get("checks", []):
                result = run_check(
                    df=df,
                    table_name=table_name,
                    check_def=check_def,
                    ref_dataframes=ref_dfs,
                )
                results.append(result)

        elapsed = time.time() - start
        return ValidationReport(results=results, elapsed_seconds=elapsed)


def validate(
    df: DataFrame,
    rules: Union[str, Path, Dict[str, Any]],
    table_name: str = "default",
    ref_dataframes: Optional[Dict[str, DataFrame]] = None,
) -> ValidationReport:
    """Convenience one-liner for single-table validation.

    Usage::

        from pyspark_dq import validate
        report = validate(spark_df, "rules.yaml")
        report.summary()
    """
    if isinstance(rules, (str, Path)):
        with open(rules, "r") as fh:
            config = yaml.safe_load(fh)
    else:
        config = rules

    dataframes = {table_name: df}
    if ref_dataframes:
        dataframes.update(ref_dataframes)

    patched = _patch_table_names(config, table_name)
    v = Validator(rules=patched, dataframes=dataframes)
    return v.run()


def _patch_table_names(config: Dict[str, Any], default: str) -> Dict[str, Any]:
    """If YAML blocks don't specify a table name, fill in the default."""
    for block in config.get("validations", []):
        if "table" not in block:
            block["table"] = default
    return config
