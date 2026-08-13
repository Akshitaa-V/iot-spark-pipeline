"""iot-spark-pipeline: a PySpark data pipeline for IoT sensor
telemetry, with Spark SQL analytics -- the real distributed data
processing engine Databricks runs on."""

from .data_generator import generate_iot_readings
from .pipeline import (
    get_spark_session,
    load_readings,
    data_quality_check,
    anomaly_summary_sql,
    building_level_rollup_sql,
    IOT_SCHEMA,
)

__all__ = [
    "generate_iot_readings",
    "get_spark_session",
    "load_readings",
    "data_quality_check",
    "anomaly_summary_sql",
    "building_level_rollup_sql",
    "IOT_SCHEMA",
]
