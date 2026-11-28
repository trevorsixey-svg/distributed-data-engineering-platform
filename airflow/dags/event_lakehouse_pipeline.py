"""Optional Airflow DAG invoking the local medallion pipeline."""
from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="synthetic_event_lakehouse",
    description="Generate synthetic events and build Bronze-Silver-Gold outputs",
    start_date=datetime(2025,1,1),
    schedule="@daily",
    catchup=False,
    tags=["portfolio","data-engineering","synthetic"],
) as dag:
    build_lakehouse=BashOperator(
        task_id="build_bronze_silver_gold",
        bash_command="cd $AIRFLOW_HOME/portfolio && python -m data_platform.pipeline --events 50000 --seed 42",
    )
