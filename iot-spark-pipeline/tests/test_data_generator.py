from src.data_generator import generate_iot_readings


def test_generate_iot_readings_correct_count():
    readings = generate_iot_readings(n_devices=3, n_readings_per_device=50, seed=0)
    assert len(readings) == 150


def test_generate_iot_readings_has_expected_fields():
    readings = generate_iot_readings(n_devices=1, n_readings_per_device=5, seed=0)
    expected_fields = {
        "device_id", "building", "timestamp", "motor_temp_c",
        "vibration_mm_s", "door_cycles", "error_code",
    }
    assert set(readings[0].keys()) == expected_fields


def test_generate_iot_readings_reproducible_with_same_seed():
    readings_a = generate_iot_readings(n_devices=2, n_readings_per_device=10, seed=42)
    readings_b = generate_iot_readings(n_devices=2, n_readings_per_device=10, seed=42)
    assert readings_a == readings_b


def test_generate_iot_readings_produces_some_overtemp_anomalies():
    """With 1000 readings and a 5% anomaly rate, there should be at
    least a few E-OVERTEMP readings -- a sanity check that the
    anomaly injection logic actually does something.
    """
    readings = generate_iot_readings(n_devices=2, n_readings_per_device=500, seed=1)
    overtemp_count = sum(1 for r in readings if r["error_code"] == "E-OVERTEMP")
    assert overtemp_count > 0
