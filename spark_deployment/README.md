# 🌍 GDELT Data Engineering Pipeline 

A completely containerized, end-to-end Data Engineering pipeline built to process the massive [GDELT Global Knowledge Graph](https://www.gdeltproject.org/) using a modern data stack. 

This project downloads raw geopolitical news data in 15-minute increments, cleans it, models it into a Star Schema using Delta Lake, orchestrates the entire flow with Apache Airflow, and visualizes global events with Trino and Apache Superset.

![Architecture Diagram](https://img.shields.io/badge/Architecture-Medallion-blue) ![Data](https://img.shields.io/badge/Dataset-GDELT-red)

## 🚀 Tech Stack
- **Compute:** Apache Spark (PySpark)
- **Orchestration:** Apache Airflow
- **Storage Format:** Delta Lake 
- **Query Engine:** Trino 
- **Business Intelligence:** Apache Superset
- **Infrastructure:** Docker & Docker Compose
- **Language:** Python 3

---

## 🏗️ Architecture Design (Medallion Pattern)

The data flows through three distinct layers representing increasing levels of data quality and structure:

1. **🥉 Bronze Layer (Ingestion):**
   - Automatically polls the GDELT `masterfilelist.txt`.
   - Downloads 15-minute CSV batches.
   - Saves raw data to local storage and updates a Delta `manifest` table to track download state and prevent duplicates.
   
2. **🥈 Silver Layer (Cleaning & Typing):**
   - Reads incrementally from the Bronze Delta tables.
   - Cleans bad records (routing them to a quarantine folder).
   - Enforces strict schemas and data types (casting timestamps, floats, etc.).
   
3. **🥇 Gold Layer (Star Schema):**
   - Transforms the flat Silver tables into a highly optimized Dimensional model.
   - **Facts (`fact_events`):** Contains the measures (NumMentions, GoldsteinScale, AvgTone) and the URL.
   - **Dimensions:** Connects to `dim_actor` (resolving CamelCase Actor names) and `dim_geography` (resolving Country Codes to full names).

---

## 📂 Project Structure

```text
├── apps/               # PySpark job entrypoints submitted to the cluster
│   ├── bronze/         # Bronze ingestion scripts
│   ├── silver/         # Silver cleaning scripts
│   ├── clean_delta.py  # Delta Lake Vacuum operation script
│   └── build_gold_star.py # Gold transformation script
├── build/              # Core business logic and shared libraries
│   ├── assets/         # Transformation logic for Medallion layers
│   ├── io/             # I/O Managers (Delta read/writes, Checkpoints, Manifests)
│   ├── schemas/        # PySpark StructTypes for GDELT data
│   └── utils/          # Configs, spark_session builders
├── conf/               # Configurations for external tools
│   ├── trino/          # Trino properties and catalog configurations
│   └── superset/       # Superset initialization scripts
├── dags/               # Airflow Directed Acyclic Graphs
│   ├── gdelt_pipeline.py    # Main hourly ELT pipeline
│   └── gdelt_maintenance.py # Weekly Delta VACUUM pipeline
├── data/               # Local data lake (Bronze, Silver, Gold, Checkpoints)
├── docker-compose.yml  # Multi-container orchestration
└── Makefile            # Shortcut commands for deploying and managing the stack
```

---

## 🛠️ Getting Started (Local Deployment)

### Prerequisites
- Docker & Docker Compose must be installed.
- Ensure Docker has at least 8GB of RAM allocated.

### 1. Start the Data Stack
Use the provided `Makefile` to spin up the core data processing cluster (Spark & Airflow):
```bash
make up
```
*Wait ~2 minutes for Airflow to initialize its backend database.*

### 2. Start the Analytics Stack
Once the data stack is running, spin up the query engine and BI tool:
```bash
make analytics-up
```

### 3. Access the UIs
All services are mapped to `localhost` on the following ports:
- **Apache Airflow:** `http://localhost:8080` (admin/admin)
- **Apache Superset:** `http://localhost:8088` (admin/admin)
- **Spark Master:** `http://localhost:8081`

---

## ⚙️ How to Run the Pipeline

You can trigger the pipeline manually via the Airflow UI, or use the Spark Submit shortcuts in the Makefile.

**To run a manual historic backfill from the command line:**

1. **Ingest Bronze (Download Data):**
   ```bash
   # Starts downloading all 15-min increments starting from year 2026
   docker exec -it gdetl-spark-master spark-submit /opt/spark/apps/bronze/ingest_bronze.py --start-year 2026
   ```

2. **Clean to Silver:**
   ```bash
   docker exec -it gdetl-spark-master spark-submit /opt/spark/apps/silver/ingest_silver.py
   ```

3. **Transform to Gold (Star Schema):**
   ```bash
   make gold
   ```

*(Note: In production, simply activate the `gdelt_hourly_pipeline` DAG in Airflow.)*

---

## 🧹 Maintenance & Configuration

**Environment Variables:**
All storage paths are dynamically configured. You can safely move this project from local laptop storage to Amazon S3 by overriding the `GDELT_DATA_BASE_PATH` environment variable in `docker-compose.yml` (e.g., `s3a://gdelt-raw-bucket/`). See `build/utils/config.py`.

**Data Cleaning:**
Because Delta Lake's time-travel feature creates a new version of a file on every update, storage can bloat quickly.
An Airflow DAG `gdelt_maintenance_cleanup` runs `@weekly` to execute the Delta `VACUUM` command, aggressively deleting old Parquet files to reclaim disk space.
