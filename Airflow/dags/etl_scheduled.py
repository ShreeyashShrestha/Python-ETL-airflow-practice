from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(seconds=10),
}

with DAG(
    dag_id="scheduled_etl",
    default_args=default_args,
    description="A simple hello world DAG",
    start_date=datetime(2025, 1, 20),
    schedule="@daily",
    catchup=False,
    max_active_runs=1, # At any point, only one active run of this DAG is allowed. Ex: if a DAG is scheduled to run hourly, and one run is still active when the next scheduled time comes, the next run will be skipped. This is useful to prevent overlapping runs of a DAG.
    tags=["scheduled", "etl"], # Tags are a way to categorize and organize your DAGs. You can use tags to filter and search for DAGs in the Airflow UI. For example, you can tag all your ETL DAGs with "etl" and then easily find them by filtering with that tag.
) as dag:

    extract = BashOperator(
        task_id="start",
        bash_command='echo "raw_data=hello" > /tmp/raw.txt',
    )
    
    # transform = BashOperator(
    #     task_id="echo_date",
    #     bash_command="cat /tmp/raw.txt | this_command_does_not_exist > /tmp/transformed.txt",  # This will intentionally fail
    # )
    
    transform = BashOperator(
       task_id="echo_date",
       bash_command="cat /tmp/raw.txt | sed \"s/hello/hello_airflow/\" > /tmp/transformed.txt",  # This will intentionally fail
    ) 
    
    load = BashOperator(
        task_id="end",
        bash_command='echo "loaded:" && cat /tmp/transformed.txt',
    )

    extract >> transform >> load