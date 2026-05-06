import logging
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago
from datetime import datetime, timedelta

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)
logger = logging.getLogger(__name__)

default_args = {
    "owner": "gdelt_user",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

SPARK_SUBMIT_CMD = "docker exec gdetl-spark-master spark-submit /opt/spark/apps/{script}"


# --- DAG 1: Incremental Pipeline (Bronze -> Silver -> Gold) ---
with DAG(
    "gdelt_incremental_pipeline",
    default_args=default_args,
    description="Incremental ELT: Bronze -> Silver -> Gold with enforced dependency order",
    schedule_interval="*/15 * * * *",
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    tags=["gdelt", "incremental", "full-pipeline"],
) as dag_incremental:
    from airflow.utils.task_group import TaskGroup

    with TaskGroup("bronze_group") as bronze_group:
        bronze_ingest = BashOperator(
            task_id="ingest_latest",
            bash_command=SPARK_SUBMIT_CMD.format(script="bronze/ingest_bronze.py"),
        )

    with TaskGroup("silver_group") as silver_group:
        silver_ingest = BashOperator(
            task_id="ingest_latest",
            bash_command=SPARK_SUBMIT_CMD.format(script="silver/ingest_silver.py"),
        )

    with TaskGroup("gold_group") as gold_group:
        gold_ingest = BashOperator(
            task_id="build_latest",
            bash_command=SPARK_SUBMIT_CMD.format(script="build_gold_star.py"),
        )

    bronze_group >> silver_group >> gold_group


# --- DAG 2: Manual Backfill Pipeline (Bronze -> Silver -> Gold) ---
# DAG params (set via trigger or conf):
#   start_date  — YYYYMMDD format (e.g. "20260101")
#   end_date    — YYYYMMDD format (e.g. "20260131"), defaults to today
#   parallelism — number of concurrent threads (default: 4)
with DAG(
    "gdelt_backfill_pipeline",
    default_args=default_args,
    description="Backfill GDELT data for a date range: Bronze -> Silver -> Gold",
    schedule_interval=None,
    start_date=datetime(2026, 1, 1),
    tags=["gdelt", "backfill", "full-pipeline"],
) as dag_backfill:
    from airflow.utils.task_group import TaskGroup

    with TaskGroup("bronze_backfill_group") as bronze_backfill_group:
        bronze_backfill = BashOperator(
            task_id="backfill_bronze",
            bash_command=(
                "docker exec gdetl-spark-master spark-submit "
                "/opt/spark/apps/bronze/ingest_bronze.py "
                "--start-date {{ dag_run.conf.get('start_date', '20260101') }} "
                "--end-date {{ dag_run.conf.get('end_date', '20260101') }} "
                "--parallelism {{ dag_run.conf.get('parallelism', 4) }}"
            ),
        )

    with TaskGroup("silver_backfill_group") as silver_backfill_group:
        silver_backfill = BashOperator(
            task_id="backfill_silver",
            bash_command=(
                "docker exec gdetl-spark-master spark-submit "
                "/opt/spark/apps/silver/ingest_silver.py "
                "--start-date {{ dag_run.conf.get('start_date', '20260101') }} "
                "--end-date {{ dag_run.conf.get('end_date', '20260101') }} "
                "--parallelism {{ dag_run.conf.get('parallelism', 4) }}"
            ),
        )

    with TaskGroup("gold_backfill_group") as gold_backfill_group:
        gold_backfill = BashOperator(
            task_id="backfill_gold",
            bash_command=(
                "docker exec gdetl-spark-master spark-submit "
                "/opt/spark/apps/build_gold_star.py "
                "--start-date {{ dag_run.conf.get('start_date', '20260101') }} "
                "--end-date {{ dag_run.conf.get('end_date', '20260101') }}"
            ),
        )

    bronze_backfill_group >> silver_backfill_group >> gold_backfill_group
