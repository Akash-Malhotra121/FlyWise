"""
Flywise Test DAG - Airflow 3.x Compatible
A simple test DAG to verify Airflow is working properly
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator

# Default arguments
default_args = {
    'owner': 'flywise',
    'depends_on_past': False,
    'start_date': datetime(2024, 11, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}

# Create DAG using context manager (Airflow 3.x syntax)
with DAG(
    dag_id='flywise_test',
    default_args=default_args,
    description='Simple test DAG for Flywise',
    schedule=None,  # Changed from schedule_interval to schedule
    catchup=False,
    tags=['test', 'flywise'],
    doc_md="""
    ## Flywise Test DAG
    
    This is a simple test DAG to verify that Airflow is working correctly.
    
    ### Tasks:
    1. **start** - Empty operator to mark the beginning
    2. **print_hello** - Python task that prints a message
    3. **print_date** - Bash task that prints current date
    4. **end** - Empty operator to mark completion
    
    ### How to Test:
    1. Toggle the DAG ON in the UI
    2. Click the play button to trigger manually
    3. Check the logs for each task
    """
) as dag:
    
    # Start task (Empty operator)
    start = EmptyOperator(
        task_id='start'
    )
    
    # Python task
    def hello_function(**context):
        """Simple Python function for testing"""
        print("="*60)
        print("FLYWISE TEST DAG - PYTHON TASK")
        print("="*60)
        print(f"Hello from Flywise!")
        print(f"DAG Run ID: {context['run_id']}")
        print(f"Execution Date: {context['execution_date']}")
        print(f"Current Time: {datetime.now()}")
        print("="*60)
        return "Python task completed successfully!"
    
    print_hello = PythonOperator(
        task_id='print_hello',
        python_callable=hello_function
    )
    
    # Bash task
    print_date = BashOperator(
        task_id='print_date',
        bash_command="""
            echo "============================================"
            echo "FLYWISE TEST DAG - BASH TASK"
            echo "============================================"
            echo "Current date and time: $(date)"
            echo "Hostname: $(hostname)"
            echo "Working directory: $(pwd)"
            echo "============================================"
        """
    )
    
    # End task (Empty operator)
    end = EmptyOperator(
        task_id='end'
    )
    
    # Define the task dependencies (workflow)
    start >> print_hello >> print_date >> end