"""pyspark-data-quality: Declarative data quality validation for PySpark."""

from pyspark_dq.validator import validate, Validator
from pyspark_dq.report import ValidationReport

__version__ = "0.1.0"
__all__ = ["validate", "Validator", "ValidationReport"]
