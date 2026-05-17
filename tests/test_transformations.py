"""Unit tests for Silver layer transformations."""
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType


@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder.master("local[2]").appName("test").getOrCreate()


@pytest.fixture
def sample_events(spark):
    schema = StructType([
        StructField("event_id", StringType()),
        StructField("sensor_id", StringType()),
        StructField("sensor_type", StringType()),
        StructField("location", StringType()),
        StructField("value", DoubleType()),
        StructField("quality", StringType()),
        StructField("timestamp", StringType()),
    ])
    data = [
        ("e1", "s001", "temperature", "factory-A", 25.0, "good", "2024-01-01T10:00:00Z"),
        ("e1", "s001", "temperature", "factory-A", 25.0, "good", "2024-01-01T10:00:00Z"),
        ("e2", "s002", "temperature", "factory-A", 999.0, "bad", "2024-01-01T10:01:00Z"),
        ("e3", "s003", "humidity", "factory-B", 55.0, "good", "2024-01-01T10:02:00Z"),
    ]
    return spark.createDataFrame(data, schema)


def test_deduplication_removes_duplicates(spark, sample_events):
    from pyspark.sql.functions import row_number, col
    from pyspark.sql.window import Window
    window = Window.partitionBy("event_id").orderBy(col("timestamp").desc())
    result = sample_events.withColumn("rn", row_number().over(window)).filter(col("rn") == 1).drop("rn")
    assert result.count() == 3


def test_bad_quality_rejected(spark, sample_events):
    from pyspark.sql.functions import col
    result = sample_events.filter(col("quality") != "bad")
    assert result.filter(col("event_id") == "e2").count() == 0


def test_temperature_threshold_flags_suspect(spark):
    from pyspark.sql.functions import col, when, lit
    data = [("e1", "temperature", 55.0, "good"), ("e2", "temperature", 25.0, "good")]
    df = spark.createDataFrame(data, ["event_id", "sensor_type", "value", "quality"])
    result = df.withColumn(
        "dq_flag",
        when((col("sensor_type") == "temperature") & ((col("value") < 10) | (col("value") > 50)), lit("SUSPECT"))
        .otherwise(lit("VALID"))
    )
    assert result.filter(col("dq_flag") == "SUSPECT").count() == 1
