# pyspark-data-quality

**Declarative, YAML-driven data quality validation for PySpark DataFrames.**

Define your data quality rules in YAML. Run them against any PySpark DataFrame. Get a clean pass/fail report. No servers, no bloat — just a library.

**GitHub Pages (static site in `docs/`):** [https://riazshaik-nm.github.io/pyspark-data-quality/](https://riazshaik-nm.github.io/pyspark-data-quality/) — currently hosts a **Buddy Copilot** marketing preview; **this library’s** API and usage are documented below and in `pyspark_dq/`.

---

## Why?

| Tool | Problem |
|---|---|
| Great Expectations | Massive footprint, steep learning curve, not PySpark-native |
| Soda Core | Requires a server or cloud account |
| dbt tests | Tied to the dbt ecosystem |
| Spark Expectations | Tightly coupled to Delta Lake |
| **pyspark-data-quality** | **YAML in, report out. Works with any PySpark DataFrame.** |

---

## Installation

```bash
pip install pyspark-data-quality
```

Or install from source:

```bash
git clone https://github.com/riazshaik-nm/pyspark-data-quality.git
cd pyspark-data-quality
pip install -e ".[dev]"
```

---

## Quick Start

**1. Define rules in YAML:**

```yaml
# rules.yaml
validations:
  - table: orders
    checks:
      - type: not_null
        columns: [order_id, customer_id]
      - type: unique
        column: order_id
      - type: accepted_values
        column: status
        values: [pending, shipped, delivered, cancelled]
      - type: freshness
        column: order_date
        max_hours: 24
```

**2. Validate in Python:**

```python
from pyspark_dq import validate

report = validate(orders_df, "rules.yaml")
report.summary()
```

**Output:**

```
==============================================================
  PySpark Data Quality Report
==============================================================
Status Table         Check                    Column           Message
--------------------------------------------------------------
✓ PASS orders        not_null                 order_id, cust…  not_null passed for [...]
✓ PASS orders        unique                   order_id         unique passed for 'order_id'
✓ PASS orders        accepted_values          status           accepted_values passed for 'status'
✓ PASS orders        freshness                order_date       freshness passed — age=1.2h, max=24h
--------------------------------------------------------------
Total: 4 | Passed: 4 | Failed: 0 | Time: 2.31s
Result: ALL CHECKS PASSED
```

---

## Supported Checks

| Check | Description | YAML Keys |
|---|---|---|
| `not_null` | No null values in column(s) | `columns` or `column` |
| `unique` | All values are distinct | `column` |
| `accepted_values` | Values in an allowed set | `column`, `values` |
| `min_value` | Minimum numeric threshold | `column`, `value` |
| `max_value` | Maximum numeric threshold | `column`, `value` |
| `row_count` | Row count within range | `min`, `max` |
| `regex_match` | Values match a regex pattern | `column`, `pattern` |
| `freshness` | Latest timestamp within N hours | `column`, `max_hours` |
| `referential_integrity` | FK exists in another DataFrame | `column`, `reference_table`, `reference_column` |
| `distributional_drift` | Mean/stddev within tolerance | `column`, `expected_mean`, `expected_stddev`, `tolerance` |

---

## Multi-Table Validation

For pipelines with multiple tables and cross-table checks:

```python
from pyspark_dq import Validator

v = Validator(rules="rules.yaml")
v.add_dataframe("orders", orders_df)
v.add_dataframe("customers", customers_df)
v.add_dataframe("order_items", items_df)

report = v.run()
report.summary()

# Fail the pipeline if any check fails
report.raise_on_fail()
```

---

## Export Results

```python
# JSON string
print(report.to_json())

# Python dict
data = report.to_dict()

# Only failures
for fail in report.failures():
    print(f"{fail.table}.{fail.column}: {fail.message}")
```

---

## Adding Custom Checks

Register your own check with a decorator:

```python
from pyspark_dq.checks import register, CheckResult

@register("custom_check")
def my_check(df, table_name, check_def, **_):
    threshold = check_def.get("threshold", 0.05)
    null_pct = df.filter(df[check_def["column"]].isNull()).count() / df.count()
    return CheckResult(
        table=table_name,
        check_type="custom_check",
        column=check_def["column"],
        passed=null_pct <= threshold,
        message=f"null rate {null_pct:.2%} vs threshold {threshold:.0%}",
    )
```

Then use it in YAML:

```yaml
checks:
  - type: custom_check
    column: email
    threshold: 0.01
```

---

## Running Tests

```bash
pip install -e ".[dev]"
pytest -v
```

---

## Project Structure

```
pyspark-data-quality/
  pyspark_dq/
    __init__.py        # Public API
    validator.py       # Core engine — loads YAML, orchestrates checks
    checks.py          # Built-in check implementations + registry
    report.py          # ValidationReport with summary, JSON, raise_on_fail
  examples/
    sample_rules.yaml  # Example multi-table rules
    demo.py            # Runnable demo with sample data
  tests/
    test_checks.py     # Pytest suite for all checks
  pyproject.toml       # Modern Python packaging
  LICENSE              # MIT
```

---

## Contributing

Contributions welcome! Please:

1. Fork the repo
2. Create a feature branch (`git checkout -b feature/my-check`)
3. Add tests for new checks
4. Submit a pull request

---

## License

MIT License. See [LICENSE](LICENSE) for details.
