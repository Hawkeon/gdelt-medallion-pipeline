# GDELT Pipeline Makefile
SHELL := /bin/bash
SPARK_MASTER_CTR := gdetl-spark-master
SPARK_SUBMIT := docker exec $(SPARK_MASTER_CTR) spark-submit

.DEFAULT_GOAL := help

.PHONY: help build up down logs ps shell pyspark spark-shell spark-ui bronze silver gold vacuum backfill clean rebuild scale-workers

help:
	@echo "GDELT Pipeline (cluster mode)"
	@echo ""
	@echo "  make up                  start spark-master + spark-worker + airflow"
	@echo "  make scale-workers N=4   scale to N workers"
	@echo "  make down                stop and remove containers"
	@echo "  make ps                  show container status"
	@echo "  make logs                tail all logs"
	@echo "  make shell               bash into spark-master"
	@echo "  make pyspark             start pyspark REPL on cluster"
	@echo "  make spark-ui            open Spark master UI URL"
	@echo "  make bronze              run bronze ingest"
	@echo "  make silver              run silver ingest"
	@echo "  make gold                run gold transform"
	@echo "  make vacuum              Delta VACUUM all tables"
	@echo "  make backfill START=.. END=..   trigger backfill DAG"
	@echo "  make rebuild             rebuild images + restart"
	@echo "  make clean               stop + remove volumes (DATA LOST)"

build:
	docker compose build

up:
	docker compose up -d --build
	@echo "Spark master UI: http://localhost:8080"
	@echo "Airflow UI:      http://localhost:8081 (admin/admin)"

scale-workers:
	@if [ -z "$(N)" ]; then echo "usage: make scale-workers N=4"; exit 1; fi
	docker compose up -d --scale spark-worker=$(N)
	@echo "scaled to $(N) workers"

down:
	docker compose down

ps:
	docker compose ps

logs:
	docker compose logs -f

shell:
	docker exec -it $(SPARK_MASTER_CTR) bash

pyspark:
	docker exec -it $(SPARK_MASTER_CTR) pyspark

spark-shell:
	docker exec -it $(SPARK_MASTER_CTR) spark-shell

spark-ui:
	@open http://localhost:8080 || xdg-open http://localhost:8080 || echo "open http://localhost:8080"

bronze:
	$(SPARK_SUBMIT) /opt/spark/apps/bronze/ingest_bronze.py $(ARGS)

silver:
	$(SPARK_SUBMIT) /opt/spark/apps/silver/ingest_silver.py $(ARGS)

gold:
	$(SPARK_SUBMIT) /opt/spark/apps/build_gold_star.py $(ARGS)

vacuum:
	$(SPARK_SUBMIT) /opt/spark/apps/vacuum.py

backfill:
	@if [ -z "$(START)" ] || [ -z "$(END)" ]; then \
		echo "usage: make backfill START=2026-01-01 END=2026-01-31 [PARALLELISM=8]"; exit 1; \
	fi
	docker exec gdetl-airflow-scheduler airflow dags trigger gdelt_pipeline \
		--conf '{"mode":"backfill","start_date":"$(shell echo $(START) | tr -d -)","end_date":"$(shell echo $(END) | tr -d -)","parallelism":$(or $(PARALLELISM),4)}'

rebuild:
	docker compose build --no-cache
	docker compose up -d

clean:
	docker compose down -v
