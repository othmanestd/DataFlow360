# Databricks notebook source

# MAGIC %md
# MAGIC # Silver Layer - Cleaned and Enriched Data
# MAGIC Deduplication, schema validation, data quality checks, enrichment.

# COMMAND ----------

from pyspark.sql.functions import col, when, lit, row_number, count, avg, stddev, to_timestamp, date_format, current_timestamp
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# COMMAND ----------

BRONZE_PATH = "/mnt/datalake/bronze/iot_events"
SILVER_PATH = "/mnt/datalake/silver/iot_events_clean"

bronze_df = spark.read.format("delta").load(BRONZE_PATH)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Deduplication

# COMMAND ----------

dedup_window = Window.partitionBy("event_id").orderBy(col("ingestion_timestamp").desc())
deduped_df = (
    bronze_df
    .withColumn("row_num", row_number().over(dedup_window))
    .filter(col("row_num") == 1)
    .drop("row_num")
)
print(f"Before dedup: {bronze_df.count()} | After dedup: {deduped_df.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Data Quality Flags

# COMMAND ----------

quality_df = deduped_df.withColumn(
    "dq_flag",
    when(col("quality") == "bad", lit("REJECTED"))
    .when(col("value").isNull(), lit("REJECTED"))
    .when((col("sensor_type") == "temperature") & ((col("value") < 10.0) | (col("value") > 50.0)), lit("SUSPECT"))
    .when((col("sensor_type") == "humidity") & ((col("value") < 10.0) | (col("value") > 100.0)), lit("SUSPECT"))
    .when((col("sensor_type") == "pressure") & ((col("value") < 950.0) | (col("value") > 1070.0)), lit("SUSPECT"))
    .when((col("sensor_type") == "vibration") & ((col("value") < 0.0) | (col("value") > 15.0)), lit("SUSPECT"))
    .otherwise(lit("VALID"))
)
quality_df.groupBy("dq_flag").count().show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Enrichment

# COMMAND ----------

silver_df = (
    quality_df
    .filter(col("dq_flag") != "REJECTED")
    .withColumn("event_timestamp", to_timestamp(col("timestamp")))
    .withColumn("event_date", date_format(col("event_timestamp"), "yyyy-MM-dd"))
    .withColumn("event_hour", date_format(col("event_timestamp"), "HH"))
    .withColumn("processed_at", current_timestamp())
    .drop("timestamp", "eh_offset", "eh_sequence")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Write Silver (MERGE upsert)

# COMMAND ----------

if DeltaTable.isDeltaTable(spark, SILVER_PATH):
    silver_table = DeltaTable.forPath(spark, SILVER_PATH)
    (
        silver_table.alias("target")
        .merge(silver_df.alias("source"), "target.event_id = source.event_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
else:
    silver_df.write.format("delta").partitionBy("event_date").save(SILVER_PATH)

spark.sql(f"OPTIMIZE delta.`{SILVER_PATH}` ZORDER BY (sensor_id, event_timestamp)")
