# apps/ — PySpark job entrypoints

```
apps/
├── bronze/ingest_bronze.py   # fetch master list, download pending batches
├── silver/ingest_silver.py   # parse + cast + merge into Silver Delta
├── build_gold_star.py        # build star schema from Silver
└── vacuum.py                 # Delta VACUUM on all tables (weekly)
```

Each script:
- Creates one SparkSession
- Reads/writes Delta under `/opt/spark/data/`
- Updates checkpoint on success
- Logs to stdout (Airflow captures)

Run manually:

```bash
make bronze ARGS="--start-date 20260101 --parallelism 8"
make silver
make gold
make vacuum
```
