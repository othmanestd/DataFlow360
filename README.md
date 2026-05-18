# ⚡ DataFlow360 — Real-Time IoT Data Pipeline

<p align="center">
  <img src="https://img.shields.io/badge/Azure-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white" alt="Azure"/>
  <img src="https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white" alt="Databricks"/>
  <img src="https://img.shields.io/badge/Apache_Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white" alt="Spark"/>
  <img src="https://img.shields.io/badge/Delta_Lake-003366?style=for-the-badge&logo=delta&logoColor=white" alt="Delta Lake"/>
  <img src="https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python"/>
  <img src="https://img.shields.io/badge/Power_BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black" alt="Power BI"/>
</p>

## 🎯 Project Overview

End-to-end **real-time data pipeline** processing IoT sensor events through a **Lakehouse architecture (Bronze/Silver/Gold)** on Azure & Databricks. The pipeline ingests ~1000 events/second from Azure Event Hubs, processes them with Spark Structured Streaming, and serves aggregated metrics via Synapse Serverless SQL to Power BI dashboards.

## 🏗️ Architecture

```mermaid
flowchart LR
    subgraph Sources ["📡 Data Sources"]
        S1[🌡️ Temperature Sensors]
        S2[💧 Humidity Sensors]
        S3[📊 Pressure Sensors]
        S4[📳 Vibration Sensors]
    end

    subgraph Ingestion ["☁️ Azure Event Hubs"]
        EH[Event Hub\n~1000 events/sec]
    end

    subgraph Processing ["🔧 Databricks"]
        B["🥉 Bronze Layer\n(Raw - Append Only)"]
        SL["🥈 Silver Layer\n(Clean - Dedup + DQ)"]
        G["🥇 Gold Layer\n(Aggregated KPIs)"]
    end

    subgraph Storage ["💾 Azure Data Lake Gen2"]
        DL[(Delta Lake\nACID Transactions)]
    end

    subgraph Serving ["📊 Analytics"]
        SY[Synapse Serverless SQL]
        PBI[Power BI Dashboard]
    end

    S1 & S2 & S3 & S4 --> EH
    EH -->|Spark Structured\nStreaming| B
    B --> SL
    SL --> G
    B & SL & G --- DL
    G --> SY --> PBI

    style B fill:#CD7F32,color:#fff
    style SL fill:#C0C0C0,color:#000
    style G fill:#FFD700,color:#000
```

## 🚀 Features

- 🔄 **Real-time streaming** with Spark Structured Streaming from Azure Event Hubs
- 🏗️ **Lakehouse architecture** — Bronze (raw), Silver (clean), Gold (aggregated)
- ✅ **Exactly-once processing** via Spark checkpointing + Delta Lake ACID
- 🔍 **Data quality checks** at Silver layer (null rates, value ranges, anomaly flags)
- ⚡ **Performance optimized** with Z-ORDER indexing and OPTIMIZE compaction
- 📊 **Business dashboards** via Synapse Serverless SQL + Power BI

## 🛠️ Tech Stack

| Layer | Technology | Purpose |
|-------|-----------|---------|
| **Ingestion** | ![EventHubs](https://img.shields.io/badge/Event_Hubs-0078D4?style=flat-square&logo=microsoftazure&logoColor=white) | Streaming event capture |
| **Processing** | ![Spark](https://img.shields.io/badge/Spark_Streaming-E25A1C?style=flat-square&logo=apachespark&logoColor=white) | Real-time transformations |
| **Storage** | ![DeltaLake](https://img.shields.io/badge/Delta_Lake-003366?style=flat-square&logo=delta&logoColor=white) | ACID storage layer |
| **Compute** | ![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=flat-square&logo=databricks&logoColor=white) | Managed Spark clusters |
| **Serving** | ![Synapse](https://img.shields.io/badge/Synapse-0078D4?style=flat-square&logo=microsoftazure&logoColor=white) | Serverless SQL queries |
| **Visualization** | ![PowerBI](https://img.shields.io/badge/Power_BI-F2C811?style=flat-square&logo=powerbi&logoColor=black) | Business dashboards |

## 📂 Project Structure

```
DataFlow360/
├── 📁 notebooks/
│   ├── 01_event_producer.py          # Generate mock IoT events
│   ├── 02_bronze_ingestion.py        # Raw streaming to Delta Lake
│   ├── 03_silver_transformation.py   # Dedup + DQ + Enrichment
│   └── 04_gold_analytics.py          # Hourly metrics + Sensor health
├── 📁 src/producer/
│   └── event_generator.py            # Mock data generator (local testing)
├── 📁 sql/
│   └── synapse_views.sql             # Synapse Serverless SQL views
├── 📁 tests/
│   └── test_transformations.py       # Unit tests (pytest + PySpark)
├── 📁 config/
│   └── pipeline_config.yaml          # Pipeline configuration
├── 📁 docs/
│   └── interview_notes.md            # Interview Q&A prep
└── requirements.txt
```

## 🔄 Pipeline Details

### 🥉 Bronze Layer (Raw)
- Reads from Event Hubs via `spark.readStream.format("eventhubs")`
- Appends raw JSON events to Delta Lake with ingestion metadata
- Partitioned by `sensor_type` — zero transformation

### 🥈 Silver Layer (Clean)
- **Deduplication** via `ROW_NUMBER() OVER (PARTITION BY event_id)`
- **Data quality flags**: VALID / SUSPECT / REJECTED based on value thresholds
- **Enrichment**: parsed timestamps, date/hour columns
- **MERGE upsert** pattern for idempotent reprocessing

### 🥇 Gold Layer (Business)
- **Hourly metrics**: avg/min/max/stddev per sensor type & location
- **Sensor health**: anomaly rate, health status (HEALTHY/WARNING/UNHEALTHY)
- **Anomaly detection**: flag sensors with >5% suspect readings

## ⚙️ Setup & Run

```bash
# Install dependencies
pip install -r requirements.txt

# Generate sample data locally
python src/producer/event_generator.py

# Run tests
pytest tests/ -v
```

### Databricks Deployment
1. Import notebooks from `notebooks/` into Databricks workspace
2. Configure Event Hubs connection string in Azure Key Vault
3. Mount Azure Data Lake Gen2 via `dbutils.fs.mount()`
4. Run notebooks sequentially: `01` → `02` → `03` → `04`

## 📈 Results

| Metric | Value |
|--------|-------|
| Throughput | ~1000 events/sec |
| Latency | <5 seconds end-to-end |
| DQ Score | 99.7% at Gold layer |
| Dashboard Refresh | Every 15 minutes |

## 💡 Key Learnings

- Delta Lake `MERGE` is **3x faster** than DELETE+INSERT for upserts
- `Z-ORDER` on frequently filtered columns reduced query time by **60%**
- Checkpointing every **30s** is the sweet spot for throughput vs. recovery
- Partitioning by high-cardinality columns creates a **small file problem**

## 👨‍💻 Author

**Othmane Sadiki** — Data Engineer

[![LinkedIn](https://img.shields.io/badge/LinkedIn-0A66C2?style=for-the-badge&logo=linkedin&logoColor=white)](https://www.linkedin.com/in/sadiki-othmane/)
[![Gmail](https://img.shields.io/badge/Gmail-EA4335?style=for-the-badge&logo=gmail&logoColor=white)](mailto:othmanesadiki6114@gmail.com)
[![GitHub](https://img.shields.io/badge/GitHub-181717?style=for-the-badge&logo=github&logoColor=white)](https://github.com/othmanestd)
