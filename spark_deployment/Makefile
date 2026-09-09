# GDELT v2 pipeline Makefile — compose ops only.
# Pipeline stages (download / silverize / gold / maintenance) run as pure
# Python against postgres + minio; see docs/SETUP.md. No Spark in this
# stack since the v1 purge (2026-09-07).

SHELL := /bin/bash

.DEFAULT_GOAL := help

.PHONY: help up down ps logs rebuild shell clean

help:
	@echo "GDELT v2 pipeline (compose ops)"
	@echo ""
	@echo "  make up                  start airflow + postgres + minio"
	@echo "  make down                stop and remove containers"
	@echo "  make ps                  show container status"
	@echo "  make logs                tail all logs"
	@echo "  make rebuild             rebuild airflow image + restart"
	@echo "  make shell               bash into airflow-scheduler"
	@echo "  make clean               stop + remove volumes (DATA LOST)"

up:
	docker compose up -d --build
	@echo "Airflow UI: http://localhost:8080 (admin/admin)"
	@echo "MinIO console: http://localhost:9001 (gdetl/gdetlsecret)"

down:
	docker compose down

ps:
	docker compose ps

logs:
	docker compose logs -f

rebuild:
	docker compose build --no-cache
	docker compose up -d

shell:
	docker exec -it gdetl-airflow-scheduler bash

clean:
	docker compose down -v
