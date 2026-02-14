import os
from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_DIR = os.environ.get("PROJECT_DIR", "/Users/maxtesler/r_d_homework/project")

with DAG(
    dag_id="process_user_profiles",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
) as dag:

    profiles_silver = BashOperator(
        task_id="user_profiles_to_silver",
        bash_command=(
            f"spark-submit {PROJECT_DIR}/spark_jobs/user_profiles_to_silver.py "
            f"--raw_file {PROJECT_DIR}/datalake/raw/user_profiles/user_profiles.json "
            f"--silver {PROJECT_DIR}/datalake/silver/user_profiles"
        ),
    )
