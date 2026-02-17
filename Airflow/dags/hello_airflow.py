# Simple DAG that prints "Hello Airflow" and the current date. 

from datetime import datetime, timedelta 

from airflow import DAG # Importing DAG class to define a DAG
from airflow.operators.bash import BashOperator # Importing BashOperator to run bash commands

# Default arguments for the DAG. 
default_args = {
    "owner": "airflow", # Owner of the DAG
    "retries": 1, # Number of retries in case of failure
    "retry_delay": timedelta(seconds=10), # Delay between retries
}

# Defining the DAG. 
with DAG(
    dag_id="hello_airflow", # Unique identifier for the DAG. 
    default_args=default_args, # Default arguments for the DAG. 
    description="A simple hello world DAG", # Description of the DAG.
    start_date=datetime(2024, 1, 20), # Start date of the DAG.
    schedule=None, # No schedule, run manually. Instead of none, you can also use daily, weekly, monthly, etc.
    catchup=False, # Do not perform backfill. Catchup will make Airflow run all the past DAG runs from the start date to the current date when you first deploy the DAG.
) as dag:

# Defining tasks using BashOperator. 
    start = BashOperator(
        task_id="start",
        bash_command='echo "START: Airflow is running"',
    )
    
    echo_date = BashOperator(
        task_id="echo_date",
        bash_command="this_command_does_not_exist",  # This will intentionally fail
    )
    
    end = BashOperator(
        task_id="end",
        bash_command='echo "END: Airflow DAG completed"',
    )
    
    # Setting up task dependencies. This is how we set the order of execution. Ex: to run echo_date, start must be completed first.
    start >> echo_date >> end