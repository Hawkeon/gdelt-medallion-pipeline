# Default values
N ?= 4
CORES ?= 2
MEM ?= 2g
SPARK_WORKER ?= 4

.PHONY: help build build-nc build-progress down run run-scaled run-d stop submit workers logs spark-help

help:
	@echo "Usage:"
	@echo "  make spark-help                 # Show Spark-specific commands"
	@echo "  make workers N=3                # Start 3 workers (default 1 core, 1g mem)"
	@echo "  make workers N=2 CORES=2 MEM=2g # Start 2 workers with 2 cores and 2g memory each"
	@echo "  make down                      # Stop all services"
	@echo "  make logs                      # View logs"

spark-help:
	@echo "Spark Commands:"
	@echo "  make build                     # Build Spark Docker image"
	@echo "  make build-nc                  # Build Spark Docker image (no cache)"
	@echo "  make build-progress            # Build Spark Docker image (no cache, plain progress)"
	@echo "  make run                       # Stop and start Spark cluster"
	@echo "  make run-scaled SPARK_WORKER=3 # Start Spark with 3 workers"
	@echo "  make run-d                     # Start Spark in detached mode"
	@echo "  make stop                      # Stop Spark services"
	@echo "  make submit app=app.py         # Submit Spark application"
	@echo "  make workers N=3               # Scale workers"
	@echo "  make down                      # Stop and remove Spark services"
	@echo "  make logs                      # View Spark logs"

build:
	docker-compose build

build-nc:
	docker-compose build --no-cache

build-progress:
	docker-compose build --no-cache --progress=plain

down:
	docker-compose down --volumes

run:
	make down && docker-compose up --no-build

run-scaled:
	make down && docker-compose up --no-build --scale spark-worker=${SPARK_WORKER}

run-d:
	make down && docker-compose up --no-build -d

stop:
	docker-compose stop

submit:
	docker exec -it gdetl-spark-master spark-submit --master spark://spark-master:7077 --deploy-mode client /opt/spark/apps/$(app)

workers:
	@echo "Starting $(N) Spark workers with $(CORES) cores and $(MEM) memory each..."
	cmd /C "set SPARK_WORKER_CORES=$(CORES) && set SPARK_WORKER_MEMORY=$(MEM) && docker-compose up -d --scale spark-worker=$(N)"

logs:
	docker-compose logs -f

# --- ETL Targets ---
# PACKAGES = --packages io.delta:delta-spark_2.12:3.0.0 ... (Now handled by spark-defaults.conf)

masterfilelist:
	docker exec -it gdetl-spark-master spark-submit /opt/spark/apps/fetch_masterfilelist.py

reset-manifest:
	docker exec -it gdetl-spark-master spark-submit /opt/spark/apps/reset_manifest.py

download:
	@if [ -z "$(BATCH)" ]; then echo "BATCH is not set. Usage: make download BATCH=YYYYMMDDHHMMSS"; exit 1; fi
	docker exec -it gdetl-spark-master spark-submit /opt/spark/apps/bronze_download_batch.py --batch $(BATCH)

silverize:
	@if [ -z "$(BATCH)" ]; then echo "BATCH is not set. Usage: make silverize BATCH=YYYYMMDDHHMMSS"; exit 1; fi
	docker exec -it gdetl-spark-master spark-submit /opt/spark/apps/silverize_events_merge.py --batch $(BATCH)

ingest-scheduler:
	docker exec -it gdetl-spark-master spark-submit /opt/spark/apps/ingest_scheduler.py --start-year $(or $(YEAR),2026) $(if $(LOOP),--loop)

gold:
	docker exec -it gdetl-spark-master spark-submit /opt/spark/apps/build_gold_star.py

# Meta-targets (mock orchestration)
ingest-latest: masterfilelist
	@echo "Checking for latest batch download..."
	# In a real shell script, we would parse the latest from manifest and call download/silverize.
	# For now, we just print instructions.
	@echo "Run 'docker exec ... apps/parsing_utils...' to find latest, then make download BATCH=..."

backfill:
	@echo "Usage: make backfill START=... END=..."
	@echo "Iterate through range and call download/silverize for each batch."

# --- Airflow Targets ---
airflow-up:
	docker-compose up -d airflow-postgres airflow-init
	@echo "Waiting for Airflow init to complete..."
	docker wait gdetl-airflow-init
	docker-compose up -d airflow-webserver airflow-scheduler
	@echo "Airflow UI available at http://localhost:8080 (admin/admin)"

airflow-down:
	docker-compose stop airflow-webserver airflow-scheduler airflow-postgres

# --- Analytics Targets ---
analytics-up:
	docker-compose up -d trino superset
	@echo "Trino interface available at http://localhost:8089"
	@echo "Superset BI available at http://localhost:8088 (login: admin/admin)"

analytics-down:
	docker-compose stop trino superset
