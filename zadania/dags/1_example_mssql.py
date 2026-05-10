from __future__ import annotations

import os
from datetime import datetime
from airflow.decorators import dag, task
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook

# Configuration
CONN_ID = "sqlstaging"  # Ensure this matches your Airflow UI Connection ID
DAG_ID = "1_example_mssql_airflow3"

@dag(
    dag_id=DAG_ID,
    schedule="@daily",
    start_date=datetime(2021, 10, 1),
    tags=["example", "airflow3"],
    catchup=False,
    template_searchpath="/opt/airflow/include", # Path where your .sql files reside
)
def mssql_example_dag():

    # 1. Create Table using the standard SQL Operator
    create_table = SQLExecuteQueryOperator(
        task_id="create_country_table",
        conn_id=CONN_ID,
        sql=r"""
        IF OBJECT_ID('Country', 'U') IS NULL
        CREATE TABLE Country (
            country_id INT NOT NULL IDENTITY(1,1) PRIMARY KEY,
            name VARCHAR(100),
            continent VARCHAR(100)
        );
        """,
    )

    # 2. Insert rows using TaskFlow and MsSqlHook
    @task(task_id="insert_mssql_task")
    def insert_mssql_hook():
        mssql_hook = MsSqlHook(mssql_conn_id=CONN_ID)
        rows = [
            ("India", "Asia"),
            ("Germany", "Europe"),
            ("Argentina", "South America"),
            ("Ghana", "Africa"),
            ("Japan", "Asia"),
            ("Namibia", "Africa"),
        ]
        target_fields = ["name", "continent"]
        mssql_hook.insert_rows(table="Country", rows=rows, target_fields=target_fields)

    # 3. Create table from an external .sql file
    # Note: Ensure create_table.sql exists in your template_searchpath
    create_external = SQLExecuteQueryOperator(
        task_id="create_table_from_external_file",
        conn_id=CONN_ID,
        sql="create_table.sql",
    )

    # 4. Populate a secondary table
    populate_users = SQLExecuteQueryOperator(
        task_id="populate_user_table",
        conn_id=CONN_ID,
        sql=r"""
            INSERT INTO Users (username, description) VALUES ('Danny', 'Musician');
            INSERT INTO Users (username, description) VALUES ('Simone', 'Chef');
            INSERT INTO Users (username, description) VALUES ('Lily', 'Florist');
            INSERT INTO Users (username, description) VALUES ('Tim', 'Pet shop owner');
        """,
        split_statements=True, # Required in Airflow 3 for multiple statements in one string
    )

    # 5. Fetching data (Results can be seen in XCom or logs)
    get_countries = SQLExecuteQueryOperator(
        task_id="get_all_countries",
        conn_id=CONN_ID,
        sql="SELECT * FROM Country;",
    )

    # 6. Parameterized Query
    get_by_continent = SQLExecuteQueryOperator(
        task_id="get_countries_from_continent",
        conn_id=CONN_ID,
        sql="SELECT * FROM Country WHERE continent = '{{ params.value }}';",
        params={"value": "Asia"},
    )

    # Define Dependencies
    # We call the @task function and link it to operators
    create_table >> insert_mssql_hook() >> create_external >> populate_users >> get_countries >> get_by_continent

# Instantiate the DAG
mssql_example_dag()