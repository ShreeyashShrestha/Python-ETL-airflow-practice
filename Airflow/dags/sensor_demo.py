# This DAG demonstrates the use of FileSensor to wait for a file to be present before proceeding with the next task. The FileSensor will check for the existence of the specified file at regular intervals (poke_interval) and will timeout if the file is not found within the specified time (timeout). If the file is found, it will proceed to the next task which simulates processing the file.

from datetime import datetime, timedelta
from airflow import DAG
from airflow.sensors.filesystem import FileSensor
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(seconds=10),
}

with DAG(
    dag_id="sensor_demo",
    default_args=default_args,
    description="A DAG demonstrating the FileSensor",
    start_date=datetime(2024, 1, 20),
    schedule=None,
    catchup=False,
    tags=["sensor", "demo"],
) as dag:

    wait_for_file = FileSensor(
        task_id="wait_for_file",
        filepath="/opt/airflow/dags/data/data_ready.txt",
        poke_interval=10, # The FileSensor will check for the file every 10 seconds. You can adjust this interval based on how frequently you expect the file to be created.
        timeout=300, # If the file is not found within 300 seconds (5 minutes), the sensor will timeout and the task will fail. You can adjust this timeout based on your use case.
        mode="reschedule", # This mode allows the sensor to free up a worker slot while it is waiting for the file, which can be more efficient in terms of resource usage. The default mode is "poke", which keeps the task running and occupies a worker slot while it is waiting.
    )
    
    process_file = BashOperator(
        task_id="process_file",
        bash_command='echo "Processing file /opt/airflow/dags/data_ready.txt"',
    )
    

    wait_for_file >> process_file
