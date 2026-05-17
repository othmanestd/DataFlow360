# Databricks notebook source

# MAGIC %md
# MAGIC # Bronze Layer - Raw Event Ingestion
# MAGIC Reads streaming events from Event Hubs and writes to Delta Lake (append-only).

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

# COMMAND ----------

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("sensor_id", StringType(), False),
    StructField("sensor_type", StringType(), False),
    StructField("location", StringType(), False),
    StructField("value", DoubleType(), False),
    StructField("unit", StringType(), False),
    StructField("timestamp", StringType(), False),
    StructField("quality", StringType(), True),
])

# COMMAND ----------

BRONZE_PATH = "/mnt/datalake/bronze/iot_events"
CHECKPOINT_PATH = "/mnt/datalake/checkpoints/bronze_iot"

EH_CONNECTION = dbutils.secrets.get(scope="keyvault", key="eh-connection-string")
eh_conf = {
    "eventhubs.connectionString": sc._jvm.org.apache.spark.eventhubs.EventHubsUtils.encrypt(EH_CONNECTION),
    "eventhubs.consumerGroup": "$Default",
    "maxEventsPerTrigger": 10000,
}

# COMMAND ----------

raw_stream = (
    spark.readStream
    .format("eventhubs")
    .options(**eh_conf)
    .load()
)

bronze_stream = (
    raw_stream
    .select(
        col("enqueuedTime").alias("eh_enqueued_time"),
        col("offset").alias("eh_offset"),
        col("sequenceNumber").alias("eh_sequence"),
        from_json(col("body").cast("string"), EVENT_SCHEMA).alias("data"),
        current_timestamp().alias("ingestion_timestamp"),
    )
    .select("eh_enqueued_time", "eh_offset", "eh_sequence", "data.*", "ingestion_timestamp")
)

# COMMAND ----------

(
    bronze_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .option("mergeSchema", "true")
    .partitionBy("sensor_type")
    .start(BRONZE_PATH)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verification

# COMMAND ----------

bronze_df = spark.read.format("delta").load(BRONZE_PATH)
print(f"Total rows: {bronze_df.count()}")
bronze_df.groupBy("sensor_type").count().show()
