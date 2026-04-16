"""Validation report — console summary, JSON export, and fail-fast support."""

from __future__ import annotations

import json
from dataclasses import dataclass, field, asdict
from typing import Any, Dict, List, Optional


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


@dataclass
class ValidationReport:
    results: List[CheckResult]
    elapsed_seconds: float = 0.0

    @property
    def total(self) -> int:
        return len(self.results)

    @property
    def passed(self) -> int:
        return sum(1 for r in self.results if r.passed)

    @property
    def failed(self) -> int:
        return sum(1 for r in self.results if not r.passed)

    @property
    def success(self) -> bool:
        return self.failed == 0

    def summary(self) -> None:
        """Print a formatted console summary of all checks."""
        col_w = {"status": 6, "table": 12, "check": 24, "column": 16, "message": 50}

        for r in self.results:
            col_w["table"] = max(col_w["table"], len(r.table) + 2)
            col_w["check"] = max(col_w["check"], len(r.check_type) + 2)
            col_w["column"] = max(col_w["column"], len(r.column or "-") + 2)

        header = (
            f"{'Status':<{col_w['status']}}"
            f"{'Table':<{col_w['table']}}"
            f"{'Check':<{col_w['check']}}"
            f"{'Column':<{col_w['column']}}"
            f"{'Message'}"
        )
        separator = "-" * len(header)

        print(f"\n{'='*len(header)}")
        print("  PySpark Data Quality Report")
        print(f"{'='*len(header)}")
        print(header)
        print(separator)

        for r in self.results:
            status_tag = f"✓ PASS" if r.passed else f"✗ FAIL"
            print(
                f"{status_tag:<{col_w['status']}}"
                f"{r.table:<{col_w['table']}}"
                f"{r.check_type:<{col_w['check']}}"
                f"{(r.column or '-'):<{col_w['column']}}"
                f"{r.message}"
            )

        print(separator)
        print(
            f"Total: {self.total} | "
            f"Passed: {self.passed} | "
            f"Failed: {self.failed} | "
            f"Time: {self.elapsed_seconds:.2f}s"
        )
        verdict = "ALL CHECKS PASSED" if self.success else "SOME CHECKS FAILED"
        print(f"Result: {verdict}\n")

    def to_dict(self) -> Dict[str, Any]:
        """Return the full report as a dictionary."""
        return {
            "summary": {
                "total": self.total,
                "passed": self.passed,
                "failed": self.failed,
                "success": self.success,
                "elapsed_seconds": round(self.elapsed_seconds, 3),
            },
            "results": [
                {
                    "table": r.table,
                    "check_type": r.check_type,
                    "column": r.column,
                    "status": r.status,
                    "message": r.message,
                    "details": r.details,
                }
                for r in self.results
            ],
        }

    def to_json(self, indent: int = 2) -> str:
        """Serialize the report to a JSON string."""
        return json.dumps(self.to_dict(), indent=indent, default=str)

    def raise_on_fail(self) -> None:
        """Raise ``AssertionError`` if any check failed."""
        if not self.success:
            failures = [r for r in self.results if not r.passed]
            msgs = [f"  [{r.table}] {r.check_type}: {r.message}" for r in failures]
            raise AssertionError(
                f"Data quality validation failed ({self.failed}/{self.total} checks):\n"
                + "\n".join(msgs)
            )

    def failures(self) -> List[CheckResult]:
        """Return only the failed checks."""
        return [r for r in self.results if not r.passed]
