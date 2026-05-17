# Databricks notebook source

# MAGIC %md
# MAGIC # Gold Layer - Business-Ready Aggregations
# MAGIC Hourly KPIs, anomaly summary, sensor health metrics.

# COMMAND ----------

from pyspark.sql.functions import col, avg, min, max, count, stddev, sum as spark_sum, when, lit, round as spark_round, current_timestamp

# COMMAND ----------

SILVER_PATH = "/mnt/datalake/silver/iot_events_clean"
GOLD_HOURLY_PATH = "/mnt/datalake/gold/hourly_metrics"
GOLD_SENSOR_HEALTH_PATH = "/mnt/datalake/gold/sensor_health"

silver_df = spark.read.format("delta").load(SILVER_PATH)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Hourly Metrics by Sensor Type and Location

# COMMAND ----------

hourly_metrics = (
    silver_df
    .groupBy("event_date", "event_hour", "sensor_type", "location")
    .agg(
        spark_round(avg("value"), 2).alias("avg_value"),
        spark_round(min("value"), 2).alias("min_value"),
        spark_round(max("value"), 2).alias("max_value"),
        spark_round(stddev("value"), 2).alias("stddev_value"),
        count("*").alias("event_count"),
        spark_sum(when(col("dq_flag") == "SUSPECT", 1).otherwise(0)).alias("suspect_count"),
    )
    .withColumn("anomaly_rate", spark_round(col("suspect_count") / col("event_count") * 100, 2))
    .withColumn("calculated_at", current_timestamp())
)
hourly_metrics.write.format("delta").mode("overwrite").partitionBy("event_date").save(GOLD_HOURLY_PATH)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sensor Health Dashboard

# COMMAND ----------

sensor_health = (
    silver_df
    .groupBy("sensor_id", "sensor_type", "location")
    .agg(
        count("*").alias("total_events"),
        spark_round(avg("value"), 2).alias("avg_value"),
        spark_sum(when(col("dq_flag") == "SUSPECT", 1).otherwise(0)).alias("suspect_events"),
        min("event_timestamp").alias("first_seen"),
        max("event_timestamp").alias("last_seen"),
    )
    .withColumn(
        "health_status",
        when(col("suspect_events") / col("total_events") > 0.1, lit("UNHEALTHY"))
        .when(col("suspect_events") / col("total_events") > 0.05, lit("WARNING"))
        .otherwise(lit("HEALTHY"))
    )
)
sensor_health.write.format("delta").mode("overwrite").save(GOLD_SENSOR_HEALTH_PATH)
sensor_health.orderBy(col("suspect_events").desc()).show(10, truncate=False)
