from datetime import datetime
from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

# Define the DAG
with DAG(
    dag_id='0_test_sql_server_connection',
    start_date=datetime(2025, 1, 1),
    schedule=None,  # Manual trigger
    catchup=False,
    tags=['testing', 'mssql'],
) as dag:

    # Task to test the connection
    # We run a simple SELECT 1 to ensure the handshake and credentials work
    test_conn = SQLExecuteQueryOperator(
        task_id='check_sql_connection',
        conn_id='sqlserver',
        sql="SELECT 1;",
    )

    test_conn