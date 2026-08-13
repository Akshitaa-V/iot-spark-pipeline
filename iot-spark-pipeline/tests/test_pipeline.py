from src.pipeline import load_readings, data_quality_check, anomaly_summary_sql, building_level_rollup_sql


def _controlled_readings():
    """A small, hand-designed dataset (not random) so every
    aggregation result below can be calculated by hand first.

    D1: 3 readings, 2 overtemp (t2, t3). avg_temp = (45+70+72)/3 = 62.33, max = 72.0
    D2: 1 reading, 0 overtemp. avg_temp = 50.0, max = 50.0
    D3: 1 reading, 1 overtemp. avg_temp = 68.0, max = 68.0

    Expected order by overtemp_events DESC: D1 (2), D3 (1), D2 (0).
    """
    return [
        {"device_id": "D1", "building": "A", "timestamp": "t1", "motor_temp_c": 45.0, "vibration_mm_s": 2.0, "door_cycles": 5, "error_code": "OK"},
        {"device_id": "D1", "building": "A", "timestamp": "t2", "motor_temp_c": 70.0, "vibration_mm_s": 8.0, "door_cycles": 3, "error_code": "E-OVERTEMP"},
        {"device_id": "D1", "building": "A", "timestamp": "t3", "motor_temp_c": 72.0, "vibration_mm_s": 8.5, "door_cycles": 4, "error_code": "E-OVERTEMP"},
        {"device_id": "D2", "building": "A", "timestamp": "t1", "motor_temp_c": 50.0, "vibration_mm_s": 2.5, "door_cycles": 10, "error_code": "OK"},
        {"device_id": "D3", "building": "B", "timestamp": "t1", "motor_temp_c": 68.0, "vibration_mm_s": 7.0, "door_cycles": 2, "error_code": "E-OVERTEMP"},
    ]


def test_load_readings_enforces_schema_and_count(spark):
    df = load_readings(spark, _controlled_readings())
    assert df.count() == 5
    assert set(df.columns) == {
        "device_id", "building", "timestamp", "motor_temp_c",
        "vibration_mm_s", "door_cycles", "error_code",
    }


def test_data_quality_check_clean_data_passes(spark):
    df = load_readings(spark, _controlled_readings())
    report = data_quality_check(df)

    assert report["total_records"] == 5
    assert report["null_sensor_values"] == 0
    assert report["out_of_range_values"] == 0
    assert report["duplicate_records"] == 0
    assert report["is_clean"] is True


def test_data_quality_check_detects_duplicates(spark):
    readings = _controlled_readings()
    readings.append(dict(readings[0]))  # exact duplicate of the first reading

    df = load_readings(spark, readings)
    report = data_quality_check(df)

    assert report["duplicate_records"] == 1
    assert report["is_clean"] is False


def test_data_quality_check_detects_out_of_range_values(spark):
    readings = _controlled_readings()
    readings.append(
        {"device_id": "D4", "building": "C", "timestamp": "t1", "motor_temp_c": 999.0,
         "vibration_mm_s": 2.0, "door_cycles": 1, "error_code": "OK"}
    )

    df = load_readings(spark, readings)
    report = data_quality_check(df)

    assert report["out_of_range_values"] == 1
    assert report["is_clean"] is False


def test_anomaly_summary_sql_matches_hand_calculation(spark):
    df = load_readings(spark, _controlled_readings())
    result = anomaly_summary_sql(spark, df).collect()

    by_device = {row["device_id"]: row for row in result}

    assert by_device["D1"]["total_readings"] == 3
    assert by_device["D1"]["overtemp_events"] == 2
    assert by_device["D1"]["avg_motor_temp_c"] == 62.33
    assert by_device["D1"]["max_motor_temp_c"] == 72.0

    assert by_device["D2"]["overtemp_events"] == 0
    assert by_device["D3"]["overtemp_events"] == 1


def test_anomaly_summary_sql_orders_by_overtemp_events_descending(spark):
    """Expected order: D1 (2 events), D3 (1 event), D2 (0 events)."""
    df = load_readings(spark, _controlled_readings())
    result = anomaly_summary_sql(spark, df).collect()

    device_order = [row["device_id"] for row in result]
    assert device_order == ["D1", "D3", "D2"]


def test_building_level_rollup_sql_matches_hand_calculation(spark):
    """Building A: 2 devices (D1, D2), 4 readings total (3+1), 2 overtemp events.
    Building B: 1 device (D3), 1 reading, 1 overtemp event.
    """
    df = load_readings(spark, _controlled_readings())
    result = building_level_rollup_sql(spark, df).collect()

    by_building = {row["building"]: row for row in result}

    assert by_building["A"]["device_count"] == 2
    assert by_building["A"]["total_readings"] == 4
    assert by_building["A"]["total_overtemp_events"] == 2

    assert by_building["B"]["device_count"] == 1
    assert by_building["B"]["total_readings"] == 1
    assert by_building["B"]["total_overtemp_events"] == 1
