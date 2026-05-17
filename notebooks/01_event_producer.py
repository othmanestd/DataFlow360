# Databricks notebook source

# MAGIC %md
# MAGIC # Event Producer - Generate Mock IoT Data

# COMMAND ----------

import json, random, uuid
from datetime import datetime
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

# COMMAND ----------

SENSOR_TYPES = ["temperature", "humidity", "pressure", "vibration"]
LOCATIONS = ["factory-A", "factory-B", "warehouse-1", "warehouse-2"]
VALUE_RANGES = {"temperature": (15.0, 45.0), "humidity": (20.0, 95.0), "pressure": (980.0, 1050.0), "vibration": (0.0, 10.0)}

def generate_events(n=10000):
    events = []
    for _ in range(n):
        st = random.choice(SENSOR_TYPES)
        lo, hi = VALUE_RANGES[st]
        events.append({
            "event_id": str(uuid.uuid4()),
            "sensor_id": f"sensor-{random.randint(1, 50):03d}",
            "sensor_type": st,
            "location": random.choice(LOCATIONS),
            "value": round(random.uniform(lo, hi), 2),
            "unit": {"temperature": "C", "humidity": "%", "pressure": "hPa", "vibration": "mm/s"}[st],
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "quality": random.choices(["good", "suspect", "bad"], weights=[90, 8, 2])[0],
        })
    return events

# COMMAND ----------

events = generate_events(50000)
schema = StructType([
    StructField("event_id", StringType()), StructField("sensor_id", StringType()),
    StructField("sensor_type", StringType()), StructField("location", StringType()),
    StructField("value", DoubleType()), StructField("unit", StringType()),
    StructField("timestamp", StringType()), StructField("quality", StringType()),
])
df = spark.createDataFrame(events, schema)
print(f"Generated {df.count()} events")
df.show(5, truncate=False)
