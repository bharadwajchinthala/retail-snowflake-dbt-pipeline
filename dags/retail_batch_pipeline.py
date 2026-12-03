"""Optional Airflow DAG: runs the same local v2 stages as the CLI.

Requires Airflow separately; not installed by base requirements. Set
RETAIL_PROJECT_ROOT and configure Airflow's worker environment with Snowflake
credentials. Avoid running this DAG on shared worker infrastructure.
"""
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

ROOT = Path(os.environ.get("RETAIL_PROJECT_ROOT",
                           str(Path(__file__).resolve().parents[1]))).resolve()
PYTHON = str(ROOT / ".venv" / "bin" / "python")
DBT = str(ROOT / ".venv" / "bin" / "dbt")
COUNT = os.environ.get("RETAIL_ORDER_COUNT", "1000")
if not COUNT.isdigit() or not 1 <= int(COUNT) <= 2000000:
    raise ValueError("RETAIL_ORDER_COUNT must be between 1 and 2000000")

common = dict(cwd=str(ROOT), append_env=True)
with DAG(
    dag_id="retail_batch_pipeline",
    description="Python -> PySpark -> Snowflake COPY INTO -> dbt",
    start_date=datetime(2026, 1, 1),
    schedule=None,  # manually triggered; no unexpected Snowflake usage
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0, "execution_timeout": timedelta(hours=2)},
    tags=["portfolio", "retail", "batch"],
) as dag:
    generate = BashOperator(
        task_id="generate_data",
        bash_command=f"{PYTHON} -m src.generate_data --count {COUNT}",
        **common,
    )
    test = BashOperator(
        task_id="unit_tests",
        bash_command=f"{PYTHON} -m pytest -q tests/",
        **common,
    )
    transform = BashOperator(
        task_id="spark_transform",
        bash_command=f"{PYTHON} -m src.transform_orders",
        **common,
    )
    load = BashOperator(
        task_id="snowflake_copy_into",
        bash_command=f"{PYTHON} -m src.load_bulk_snowflake",
        **common,
    )
    dbt = BashOperator(
        task_id="dbt_build",
        bash_command=f"{DBT} build --project-dir dbt",
        **common,
    )
    generate >> test >> transform >> load >> dbt
