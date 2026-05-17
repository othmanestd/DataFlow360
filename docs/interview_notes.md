# DataFlow360 - Notes pour Entretien

## Pitch (30 secondes)
"J'ai concu un pipeline de donnees temps reel qui ingere des evenements IoT
via Azure Event Hubs, les traite avec Spark Structured Streaming sur Databricks,
et les structure dans une architecture Lakehouse Bronze/Silver/Gold sur Delta Lake.
Les donnees agregees sont exposees via Synapse Serverless et visualisees dans Power BI."

## Questions frequentes

### "Pourquoi Event Hubs plutot que Kafka ?"
Event Hubs est le service natif Azure, compatible Kafka protocol, avec scaling
automatique en Throughput Units. Pour un projet 100% Azure, c'est le choix
naturel. En production multi-cloud, Kafka serait preferable.

### "Comment gerez-vous l'exactly-once processing ?"
Trois mecanismes : (1) Spark checkpointing pour tracker l'offset Event Hubs,
(2) Delta Lake ACID transactions pour des ecritures atomiques,
(3) Deduplication par event_id au Silver layer via window function.

### "Pourquoi Delta Lake plutot que Parquet brut ?"
Delta Lake apporte : ACID transactions, time travel, schema evolution,
OPTIMIZE + Z-ORDER pour la performance, et MERGE pour les upserts.

### "Comment optimisez-vous les performances ?"
- Partitionnement par sensor_type (Bronze) et event_date (Silver/Gold)
- Z-ORDER par sensor_id et event_timestamp
- OPTIMIZE regulier pour compacter les petits fichiers
- Cache des DataFrames intermediaires quand reutilises

### "Quelles difficultes avez-vous rencontrees ?"
1. Small file problem - le streaming creait des milliers de petits fichiers.
   Solution : OPTIMIZE + trigger interval de 30s.
2. Schema evolution - nouveau champ ajoute par le producteur.
   Solution : mergeSchema=true + validation au Silver layer.
3. Late arriving data - evenements avec 1h+ de retard.
   Solution : watermark de 2h + upsert MERGE au Silver.

### "Quel volume de donnees ?"
~1000 events/sec en pic, ~86M events/jour, ~5 Go/jour en Bronze.
Apres agregation Gold : ~500 Mo/jour.
