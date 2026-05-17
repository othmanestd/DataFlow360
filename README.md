# DataFlow360 - Real-Time Data Pipeline

## Overview
End-to-end real-time data pipeline processing IoT sensor events through
a Lakehouse architecture (Bronze/Silver/Gold) on Azure & Databricks.

## Architecture
![Architecture](architecture/architecture.png)

**Data Flow:**
1. **Ingestion** - Azure Event Hubs captures streaming IoT events (~1000 events/sec)
2. **Bronze** - Spark Structured Streaming writes raw data to Delta Lake (append-only)
3. **Silver** - PySpark transformations: deduplication, schema validation, enrichment
4. **Gold** - Aggregated business metrics: hourly averages, anomaly flags, KPIs
5. **Serving** - Synapse Serverless SQL views + Power BI dashboards

## Tech Stack
| Layer | Technology |
|-------|-----------|
| Ingestion | Azure Event Hubs, Spark Structured Streaming |
| Storage | Azure Data Lake Gen2, Delta Lake |
| Processing | Databricks (Apache Spark 3.x), PySpark |
| Serving | Azure Synapse Analytics (Serverless SQL) |
| Visualization | Power BI |
| Language | Python, SQL |

## Key Features
- **Exactly-once processing** with Spark checkpointing + Delta Lake ACID transactions
- **Schema evolution** handled via Delta Lake schema merge
- **Optimized storage** with Z-ORDER indexing and OPTIMIZE compaction
- **Data quality** checks at Silver layer (null rates, value ranges, freshness)

## Project Structure
```
DataFlow360/
|-- README.md
|-- architecture/
|   +-- architecture.png
|-- notebooks/
|   |-- 01_event_producer.py
|   |-- 02_bronze_ingestion.py
|   |-- 03_silver_transformation.py
|   +-- 04_gold_analytics.py
|-- src/
|   +-- producer/
|       +-- event_generator.py
|-- sql/
|   +-- synapse_views.sql
|-- tests/
|   +-- test_transformations.py
|-- config/
|   +-- pipeline_config.yaml
|-- data/
|   +-- sample/
|-- docs/
|   +-- interview_notes.md
|-- requirements.txt
+-- .gitignore
```

## Setup & Run

### Local Testing
```bash
pip install -r requirements.txt
python src/producer/event_generator.py
pytest tests/ -v
```

### Databricks
1. Import notebooks from `notebooks/` into your Databricks workspace
2. Configure Azure Event Hubs connection in Key Vault
3. Mount Azure Data Lake Gen2 storage
4. Run notebooks in order: 01 -> 02 -> 03 -> 04

## Results
- Pipeline processes ~1000 events/second with <5s latency
- 99.7% data quality score at Gold layer
- Dashboard refreshes every 15 minutes

## Lessons Learned
- Delta Lake MERGE is 3x faster than DELETE+INSERT for upserts
- Z-ORDER on frequently filtered columns reduced query time by 60%
- Checkpointing every 30s balances throughput vs. recovery

## Author
**Othmane Sadiki** - [LinkedIn](https://www.linkedin.com/in/sadiki-othmane/) - othmanesadiki6114@gmail.com
