from datetime import datetime
import os
from airflow import DAG
from airflow.operators.bash import BashOperator
PROJECT_DIR = os.environ.get("DISCAGEM_PROJECT_DIR", "/opt/airflow/dags_repo/discagem_data_pipeline")
default_args = {"owner":"gui","depends_on_past":False,"retries":0}
with DAG("discagem_data_pipeline", default_args=default_args, start_date=datetime(2025,1,1),
         schedule_interval=None, catchup=False, description="Pipeline de discagem com PySpark") as dag:
    run_spark = BashOperator(task_id="run_spark_job",
        bash_command="cd {{ params.project_dir }} && python -m src.main --run-date {{ ds }}",
        params={"project_dir": PROJECT_DIR})
