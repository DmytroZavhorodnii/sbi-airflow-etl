from airflow.decorators import dag, task
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule
from datetime import datetime
import random

@dag(
    dag_id="airflow3_complex_logic_demo",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["branching", "dependencies"]
)
def branching_demo():

    @task.branch()
    def check_priority_status():
        """
        Decision point: Returns the task_id of the path to follow.
        """
        is_priority = random.choice([True, False])
        if is_priority:
            return "process_priority_path"
        return "standard_processing_group.start_standard_tasks"

    # --- Path A: Priority ---
    @task()
    def process_priority_path():
        print("Running high-speed priority logic...")

    # --- Path B: Standard (using TaskGroup) ---
    from airflow.utils.task_group import TaskGroup
    
    with TaskGroup(group_id="standard_processing_group") as standard_group:
        start_standard = EmptyOperator(task_id="start_standard_tasks")
        
        @task()
        def standard_task_1():
            return "Data Part 1"
            
        @task()
        def standard_task_2():
            return "Data Part 2"

        start_standard >> [standard_task_1(), standard_task_2()]

    # --- Rejoin Path ---
    @task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    def final_report():
        """
        This task runs as long as at least one branch succeeded 
        and nothing failed. This prevents the task from being 
        skipped just because one branch wasn't taken.
        """
        print("Generating final summary for the chosen path.")

    # --- Defining Dependencies ---
    check_priority_status_task = check_priority_status()
    
    # Define the branching links
    check_priority_status_task >> [process_priority_path(), standard_group]
    
    # Define the rejoin link
    [process_priority_path(), standard_group] >> final_report()

branching_demo()