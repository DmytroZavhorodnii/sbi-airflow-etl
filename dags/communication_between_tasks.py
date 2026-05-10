from airflow.decorators import dag, task
from datetime import datetime

@dag(
    dag_id="airflow3_task_communication",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["xcom", "communication"]
)
def communication_demo():

    # 1. Simple Return (Direct XCom)
    @task()
    def produce_single_value():
        """Returns a string that will be stored in XCom."""
        return "Secret_API_Key_12345"

    # 2. Multiple Values (Dictionary XCom)
    @task()
    def produce_multiple_values():
        """Returning a dict allows downstream tasks to pick specific keys."""
        return {
            "row_count": 1500,
            "status": "validated",
            "batch_id": "B-99"
        }

    # 3. Consuming XComs via Arguments
    @task()
    def consume_values(api_key: str, metadata: dict):
        """
        Airflow automatically maps the upstream return values 
        to these function arguments.
        """
        print(f"Using API Key: {api_key}")
        print(f"Processing {metadata['row_count']} rows for batch {metadata['batch_id']}.")

    # 4. Manual XCom Pull (For non-TaskFlow or complex scenarios)
    @task()
    def manual_pull_example(ti=None):
        """
        Using the Task Instance (ti) object to pull data 
        from a specific task by ID.
        """
        # Pulling the 'status' key specifically from 'produce_multiple_values'
        status = ti.xcom_pull(task_ids='produce_multiple_values', key='return_value')['status']
        print(f"Manually pulled status: {status}")

    # --- Defining Dependencies and Data Flow ---
    
    # We capture the output of the producers
    key = produce_single_value()
    meta = produce_multiple_values()

    # We pass those outputs into the consumer
    # Airflow creates the dependency: (produce_single_value & produce_multiple_values) >> consume_values
    consume_values(api_key=key, metadata=meta)
    
    # Manual task still needs a dependency link
    meta >> manual_pull_example()

communication_demo()