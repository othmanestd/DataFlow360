"""
Generates mock IoT sensor events for local testing.
Simulates the Event Hubs stream with realistic data patterns.
"""
import json
import random
import uuid
from datetime import datetime, timedelta
from typing import Generator


SENSOR_TYPES = ["temperature", "humidity", "pressure", "vibration"]
LOCATIONS = ["factory-A", "factory-B", "warehouse-1", "warehouse-2"]


def generate_event() -> dict:
    """Generate a single mock IoT sensor event."""
    sensor_type = random.choice(SENSOR_TYPES)
    value_ranges = {
        "temperature": (15.0, 45.0),
        "humidity": (20.0, 95.0),
        "pressure": (980.0, 1050.0),
        "vibration": (0.0, 10.0),
    }
    low, high = value_ranges[sensor_type]

    return {
        "event_id": str(uuid.uuid4()),
        "sensor_id": f"sensor-{random.randint(1, 50):03d}",
        "sensor_type": sensor_type,
        "location": random.choice(LOCATIONS),
        "value": round(random.uniform(low, high), 2),
        "unit": {"temperature": "C", "humidity": "%", "pressure": "hPa", "vibration": "mm/s"}[sensor_type],
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "quality": random.choices(["good", "suspect", "bad"], weights=[90, 8, 2])[0],
    }


def generate_batch(size: int = 100) -> list:
    """Generate a batch of mock events."""
    return [generate_event() for _ in range(size)]


def stream_events(events_per_second: int = 10) -> Generator:
    """Continuously generate events at the specified rate."""
    import time
    while True:
        yield generate_event()
        time.sleep(1.0 / events_per_second)


if __name__ == "__main__":
    events = generate_batch(1000)
    with open("data/sample/events_sample.json", "w") as f:
        for event in events:
            f.write(json.dumps(event) + chr(10)")
    print(f"Generated {len(events)} events to data/sample/events_sample.json")
