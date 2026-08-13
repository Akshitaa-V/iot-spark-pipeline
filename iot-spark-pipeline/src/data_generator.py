"""
Synthetic IoT sensor data, generated in the shape of elevator/
escalator telemetry (motor temperature, vibration, door cycle count,
error codes) -- the same kind of IoT data an elevator/urban mobility
company's data platform would ingest. Self-contained, no external
data source required.
"""

from __future__ import annotations
import random
from datetime import datetime, timedelta


def generate_iot_readings(n_devices: int = 5, n_readings_per_device: int = 200, seed: int = 0) -> list[dict]:
    """Generates synthetic IoT sensor readings for a fleet of devices
    (e.g. elevators), with a mix of normal and anomalous readings.
    """
    rng = random.Random(seed)
    readings = []
    base_time = datetime(2026, 1, 1)

    for device_idx in range(n_devices):
        device_id = f"ELEVATOR-{device_idx + 1:03d}"
        building = rng.choice(["Building A", "Building B", "Building C"])

        for reading_idx in range(n_readings_per_device):
            timestamp = base_time + timedelta(minutes=reading_idx * 15)

            # Occasionally simulate an anomalous reading (elevated
            # temperature/vibration), the same pattern a real
            # predictive-maintenance pipeline needs to catch.
            is_anomaly = rng.random() < 0.05

            motor_temp_c = rng.gauss(45, 3) if not is_anomaly else rng.gauss(75, 5)
            vibration_mm_s = rng.gauss(2.0, 0.5) if not is_anomaly else rng.gauss(8.0, 1.5)
            door_cycles = rng.randint(0, 20)
            error_code = "E-OVERTEMP" if motor_temp_c > 65 else "OK"

            readings.append(
                {
                    "device_id": device_id,
                    "building": building,
                    "timestamp": timestamp.isoformat(),
                    "motor_temp_c": round(motor_temp_c, 2),
                    "vibration_mm_s": round(vibration_mm_s, 2),
                    "door_cycles": door_cycles,
                    "error_code": error_code,
                }
            )

    return readings
