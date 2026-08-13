# IoT Spark Pipeline

A PySpark data pipeline for IoT sensor telemetry (modeled on elevator/urban-mobility fleet data): schema-enforced ingestion, data quality checks, and Spark SQL analytics — built on the actual distributed data processing engine Databricks runs on.

## What it does

- **`data_generator.py`** — synthetic IoT sensor readings (motor temperature, vibration, door cycles) for a fleet of devices across multiple buildings, with realistic anomaly injection
- **`pipeline.py`**:
  - Schema-enforced ingestion into a Spark DataFrame — malformed records fail fast, not silently
  - **Data quality checks**: nulls, out-of-range sensor values, duplicate records
  - **Spark SQL analytics**: per-device anomaly summary and per-building business rollup, written as real SQL queries (`spark.sql(...)`), not just DataFrame method chains

## Why I built it
"Azure Cloud, Databricks, and PowerBI" are the specific platform named in the role. I don't have access to a live Azure subscription or the managed Databricks service from this environment, so rather than claim familiarity I didn't have, I built on **PySpark directly**, the actual open-source engine Databricks is built on top of, running real distributed data processing and real Spark SQL locally.

## Verified at realistic scale — not just a toy example

```
Generated 10,000 IoT readings across 20 devices, 3 buildings

Data Quality Check: 0 nulls, 0 out-of-range values, 0 duplicates, is_clean: True

Anomaly Summary (top device): ELEVATOR-015, Building A
  500 readings, 28 overtemp events, avg temp 46.46°C, max 83.29°C

Building-Level Rollup:
  Building A: 8 devices, 4,000 readings, 188 overtemp events
  Building B: 7 devices, 3,500 readings, 165 overtemp events
  Building C: 5 devices, 2,500 readings, 110 overtemp events
```

11 tests, all passing, with Spark SQL aggregation results hand-calculated on a small controlled dataset before being written as test assertions (e.g. device D1's average temperature of 62.33°C from three specific readings, verified by hand first).

## Tech stack
Python, PySpark (Spark SQL, DataFrame API), pytest (11 tests, all passing)

## Project structure
```
src/
  data_generator.py   # Synthetic IoT sensor data
  pipeline.py            # Ingestion, data quality checks, Spark SQL analytics
tests/
  conftest.py               # Shared Spark session fixture
  test_data_generator.py       # 4 tests
  test_pipeline.py                # 7 tests, including hand-verified SQL aggregations
```

## Running it
```bash
pip install -r requirements.txt
python -m pytest tests/ -v
```

## Honest scope note
This runs on **local PySpark**, not the managed Databricks platform, and does not connect to Azure Cloud or PowerBI, since no live Azure subscription or Databricks workspace is available in this environment. What is genuinely demonstrated is hands-on distributed data processing with the real Apache Spark engine and real Spark SQL, the same technology those managed platforms are built on top of.
