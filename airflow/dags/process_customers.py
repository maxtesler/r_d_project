import os
from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_DIR = os.environ.get("PROJECT_DIR", "/Users/maxtesler/r_d_homework/project")

with DAG(
    dag_id="process_customers",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
) as dag:

    customers_bronze = BashOperator(
        task_id="customers_to_bronze",
        bash_command=(
            f"spark-submit {PROJECT_DIR}/spark_jobs/customers_to_bronze.py "
            f"--raw {PROJECT_DIR}/datalake/raw/customers "
            f"--bronze {PROJECT_DIR}/datalake/bronze/customers "
            f"--checkpoint {PROJECT_DIR}/checkpoints/customers_bronze.json"
        ),
    )

    customers_silver = BashOperator(
        task_id="customers_to_silver",
        bash_command=(
            f"spark-submit {PROJECT_DIR}/spark_jobs/customers_to_silver.py "
            f"--raw {PROJECT_DIR}/datalake/raw/customers "
            f"--silver {PROJECT_DIR}/datalake/silver/customers"
        ),
    )

    customers_bronze >> customers_silver
