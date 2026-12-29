# weather-medallion-pipeline

# 🌦️ End-to-End Weather Medallion Data Engineering Pipeline (Databricks & PySpark)

Production-grade Medallion Architecture (Bronze → Silver → Gold) built on Databricks, Delta Lake, PySpark, and Unity Catalog ingesting real-time & multi-city weather data from the Open-Meteo API.

## 🏗️ Architecture Flow
Open-Meteo REST API ➔ Unity Catalog Volume (Raw JSON) ➔ Auto Loader / Bronze Delta ➔ Silver Delta (DQ + Dedup + MERGE) ➔ Gold Delta (Window KPIs + Alerts) ➔ Databricks Workflows & CI/CD

## 🚀 Key Engineering Features Implemented
- **Ingestion (01, 02, 06, 11):** Multi-city REST API ingestion with explicit StructType schemas, Unity Catalog Volumes landing zone, and Spark Structured Streaming **Auto Loader (cloudFiles)**.
- **Data Quality & Governance (09, 10):** Quarantine table (weather_quarantine) isolating out-of-range/null records, Unity Catalog 3-level namespace, lineage tracking, and analyst views.
- **Delta Lake & Performance (05, 07, 08, 12):** ACID MERGE (Upsert), Time Travel, OPTIMIZE ZORDER BY, VACUUM, Broadcast Joins, Partitioning, Salting for data skew, and mergeSchema evolution.
- **Orchestration & DevOps (databricks.yml, .github/workflows/ci_cd.yml):** Automated multi-task Databricks Workflow (Bronze → Silver → Gold), Databricks Asset Bundles (DAB), and GitHub Actions CI/CD.
