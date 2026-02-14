import os
from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_DIR = os.environ.get("PROJECT_DIR", "/Users/maxtesler/r_d_homework/project")

with DAG(
    dag_id="process_sales",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
) as dag:

    sales_bronze = BashOperator(
        task_id="sales_to_bronze",
        bash_command=(
            f"spark-submit {PROJECT_DIR}/spark_jobs/sales_to_bronze.py "
            f"--raw {PROJECT_DIR}/datalake/raw/sales "
            f"--bronze {PROJECT_DIR}/datalake/bronze/sales "
            f"--checkpoint {PROJECT_DIR}/checkpoints/sales_bronze.json"
        ),
    )

    sales_silver = BashOperator(
        task_id="sales_to_silver",
        bash_command=(
            f"spark-submit {PROJECT_DIR}/spark_jobs/sales_to_silver.py "
            f"--bronze {PROJECT_DIR}/datalake/bronze/sales "
            f"--silver {PROJECT_DIR}/datalake/silver/sales "
            f"--checkpoint {PROJECT_DIR}/checkpoints/sales_silver.json"
        ),
    )

    sales_bronze >> sales_silver
