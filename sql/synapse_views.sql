-- Synapse Serverless SQL views over Gold Delta Lake tables

-- Hourly metrics view for Power BI
CREATE OR ALTER VIEW gold.vw_hourly_metrics AS
SELECT
    event_date, event_hour, sensor_type, location,
    avg_value, min_value, max_value, stddev_value,
    event_count, suspect_count, anomaly_rate
FROM OPENROWSET(
    BULK 'https://datalakegen2.dfs.core.windows.net/gold/hourly_metrics/',
    FORMAT = 'DELTA'
) AS metrics;

-- Sensor health view
CREATE OR ALTER VIEW gold.vw_sensor_health AS
SELECT
    sensor_id, sensor_type, location,
    total_events, avg_value, suspect_events, health_status,
    first_seen, last_seen,
    ROUND(CAST(suspect_events AS FLOAT) / total_events * 100, 2) AS anomaly_pct
FROM OPENROWSET(
    BULK 'https://datalakegen2.dfs.core.windows.net/gold/sensor_health/',
    FORMAT = 'DELTA'
) AS health;

-- Top anomalies last 24h
CREATE OR ALTER VIEW gold.vw_recent_anomalies AS
SELECT sensor_id, sensor_type, location, event_count, anomaly_rate
FROM gold.vw_hourly_metrics
WHERE event_date >= CAST(DATEADD(DAY, -1, GETDATE()) AS DATE)
  AND anomaly_rate > 5.0
ORDER BY anomaly_rate DESC;
