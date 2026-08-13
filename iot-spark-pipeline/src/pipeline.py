"""
A PySpark data pipeline for processing IoT sensor telemetry at
scale: schema-enforced ingestion, data quality checks, and Spark SQL
analytics -- the same distributed data processing engine Databricks
runs on, used here directly rather than through the Databricks
managed platform (see README for the honest scope note).
"""

from __future__ import annotations
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
from pyspark.sql import functions as F


IOT_SCHEMA = StructType(
    [
        StructField("device_id", StringType(), nullable=False),
        StructField("building", StringType(), nullable=False),
        StructField("timestamp", StringType(), nullable=False),
        StructField("motor_temp_c", DoubleType(), nullable=False),
        StructField("vibration_mm_s", DoubleType(), nullable=False),
        StructField("door_cycles", IntegerType(), nullable=False),
        StructField("error_code", StringType(), nullable=False),
    ]
)


def get_spark_session(app_name: str = "iot-pipeline") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def load_readings(spark: SparkSession, readings: list[dict]) -> DataFrame:
    """Loads raw IoT readings into a schema-enforced Spark DataFrame
    -- malformed records fail fast at ingestion rather than causing
    silent errors downstream.
    """
    return spark.createDataFrame(readings, schema=IOT_SCHEMA)


def data_quality_check(df: DataFrame) -> dict:
    """Runs basic data quality checks: nulls, out-of-range sensor
    values, and duplicate readings -- the "assist with data quality
    control processes and ensure accuracy" step a real pipeline
    needs before anyone trusts the data.
    """
    total_count = df.count()
    null_count = df.filter(
        F.col("motor_temp_c").isNull() | F.col("vibration_mm_s").isNull()
    ).count()
    out_of_range_count = df.filter(
        (F.col("motor_temp_c") < -20) | (F.col("motor_temp_c") > 150)
    ).count()
    duplicate_count = total_count - df.dropDuplicates(
        ["device_id", "timestamp"]
    ).count()

    return {
        "total_records": total_count,
        "null_sensor_values": null_count,
        "out_of_range_values": out_of_range_count,
        "duplicate_records": duplicate_count,
        "is_clean": null_count == 0 and out_of_range_count == 0 and duplicate_count == 0,
    }


def anomaly_summary_sql(spark: SparkSession, df: DataFrame) -> DataFrame:
    """Uses Spark SQL directly to summarize anomalous readings per
    device -- SQL as the actual query interface, not just a data
    format.
    """
    df.createOrReplaceTempView("iot_readings")

    return spark.sql(
        """
        SELECT
            device_id,
            building,
            COUNT(*) AS total_readings,
            SUM(CASE WHEN error_code = 'E-OVERTEMP' THEN 1 ELSE 0 END) AS overtemp_events,
            ROUND(AVG(motor_temp_c), 2) AS avg_motor_temp_c,
            ROUND(MAX(motor_temp_c), 2) AS max_motor_temp_c
        FROM iot_readings
        GROUP BY device_id, building
        ORDER BY overtemp_events DESC
        """
    )


def building_level_rollup_sql(spark: SparkSession, df: DataFrame) -> DataFrame:
    """A business-level rollup (per building, not per device) --
    the kind of aggregation a stakeholder report or dashboard needs,
    combining IoT sensor data with a business dimension (building).
    """
    df.createOrReplaceTempView("iot_readings")

    return spark.sql(
        """
        SELECT
            building,
            COUNT(DISTINCT device_id) AS device_count,
            COUNT(*) AS total_readings,
            SUM(CASE WHEN error_code = 'E-OVERTEMP' THEN 1 ELSE 0 END) AS total_overtemp_events
        FROM iot_readings
        GROUP BY building
        ORDER BY total_overtemp_events DESC
        """
    )
