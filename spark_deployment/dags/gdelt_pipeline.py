"""
Single parameterized DAG for GDELT pipeline.

Modes:
  - incremental (default): runs on schedule, resumes from checkpoint
  - backfill: one-shot for a date range, no schedule

Trigger backfill:
  airflow dags trigger gdelt_pipeline \
    --conf '{"mode":"backfill","start_date":"20260101","end_date":"20260131","parallelism":8}'
"""
import logging
import re
import subprocess
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

logger = logging.getLogger(__name__)

default_args = {
    "owner": "gdelt",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

SPARK_CONTAINER = "gdetl-spark-master"

# Whitelist regex: YYYYMMDD digits only.
_DATE_RE = re.compile(r"^\d{8}$")
# Whitelist regex: positive int.
_INT_RE = re.compile(r"^\d{1,6}$")


def _safe_date(v):
    return v if isinstance(v, str) and _DATE_RE.match(v) else None


def _safe_int(v, default):
    if isinstance(v, int) and v >= 0:
        return v
    if isinstance(v, str) and _INT_RE.match(v):
        return int(v)
    return default


def _stage_cmd(stage: str, conf: dict) -> list[str]:
    """Build argv list. No shell. Args validated against whitelist."""
    mode = conf.get("mode", "incremental")
    start = _safe_date(conf.get("start_date"))
    end = _safe_date(conf.get("end_date"))
    parallelism = _safe_int(conf.get("parallelism", 4), 4)

    if stage == "vacuum":
        return [
            "docker", "exec", SPARK_CONTAINER,
            "spark-submit", "/opt/spark/apps/vacuum.py",
        ]

    script_map = {
        "bronze": "bronze/ingest_bronze.py",
        "silver": "silver/ingest_silver.py",
        "gold": "build_gold_star.py",
    }
    if stage not in script_map:
        raise ValueError(f"unknown stage: {stage}")

    cmd = ["docker", "exec", SPARK_CONTAINER, "spark-submit", f"/opt/spark/apps/{script_map[stage]}"]

    if mode == "backfill" and start:
        cmd += ["--start-date", start]
        if end:
            cmd += ["--end-date", end]

    if stage in ("bronze", "silver"):
        cmd += ["--parallelism", str(parallelism)]

    return cmd


def _stage_runner(stage: str, **context) -> None:
    conf = {}
    try:
        conf = context["dag_run"].conf or {}
    except Exception:
        pass
    if not isinstance(conf, dict):
        conf = {}

    cmd = _stage_cmd(stage, conf)
    logger.info("[%s] %s", stage, " ".join(cmd))
    res = subprocess.run(cmd, check=False, capture_output=True, text=True)
    if res.returncode != 0:
        logger.error("stdout: %s", res.stdout)
        logger.error("stderr: %s", res.stderr)
        raise RuntimeError(f"{stage} failed exit={res.returncode}")
    logger.info(res.stdout)


with DAG(
    dag_id="gdelt_pipeline",
    default_args=default_args,
    description="GDELT ETL: bronze -> silver -> gold (incremental or backfill)",
    schedule_interval="*/15 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["gdelt"],
) as dag:
    bronze = PythonOperator(task_id="bronze", python_callable=_stage_runner, op_kwargs={"stage": "bronze"})
    silver = PythonOperator(task_id="silver", python_callable=_stage_runner, op_kwargs={"stage": "silver"})
    gold = PythonOperator(
        task_id="gold", python_callable=_stage_runner, op_kwargs={"stage": "gold"},
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )
    bronze >> silver >> gold


with DAG(
    dag_id="gdelt_vacuum",
    default_args=default_args,
    description="Weekly Delta VACUUM on all GDELT tables",
    schedule_interval="0 3 * * 0",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["gdelt", "maintenance"],
) as vacuum_dag:
    PythonOperator(task_id="vacuum", python_callable=_stage_runner, op_kwargs={"stage": "vacuum"})
