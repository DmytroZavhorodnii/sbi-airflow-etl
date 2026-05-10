from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.operators.python import BranchPythonOperator
from airflow.decorators import task
from datetime import datetime
import pandas as pd

# NOTE - THIS IS AN INCOMPLETE/EXAMPLE DAG

with DAG(
    dag_id="etl_sql_to_duckdb",
    schedule="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["example", "hybrid"],
) as dag:

    # 1. Operator approach (SQL)
    clear_staging = SQLExecuteQueryOperator(
        task_id="clear_staging",
        conn_id="sqlstaging",
        sql="TRUNCATE TABLE staging_table",
    )

    # 2. TaskFlow API (Pandas)
    @task
    def transform_data_with_pandas():
        # TODO: Add real SQL query and connection hook
        df = pd.DataFrame()
        return df.to_json()

    # 3. Branching
    def check_data_quality(**kwargs):
        # TODO: Add real data quality logic
        return "load_to_duckdb"

    branching = BranchPythonOperator(
        task_id="check_quality",
        python_callable=check_data_quality,
    )

    clear_staging >> transform_data_with_pandas() >> branching
