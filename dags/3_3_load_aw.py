from airflow.decorators import dag, task
from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook
from datetime import datetime
import pandas as pd
import duckdb
from sqlalchemy import create_engine
import os

# Define the location for your DuckDB file (inside the container)
DUCKDB_PATH = "/opt/airflow/data/adventure_works.duckdb"

@dag(
    dag_id='3_3_mssql_to_duckdb_export',
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=['export', 'duckdb']
)
def export_to_duckdb():

    @task()
    def export_dim_product():
        # 1. Connect to SQL Server Staging
        hook = MsSqlHook(mssql_conn_id="sqlstaging")
        engine = hook.get_sqlalchemy_connection()
        
        # 2. Fetch the transformed DimProduct
        # We use the 'prd_DimProduct' table created in the previous ETL step
        df = pd.read_sql_query('SELECT * FROM AWStaging.dim.prd_DimProduct', engine)
        
        # 3. Ensure the data directory exists
        os.makedirs(os.path.dirname(DUCKDB_PATH), exist_ok=True)
        
        # 4. Connect to DuckDB and Load
        # 'conn' acts as a standard SQL connection
        conn = duckdb.connect(DUCKDB_PATH)
        
        # DuckDB can "see" the 'df' variable in the local scope
        conn.execute("CREATE SCHEMA IF NOT EXISTS mart;")
        conn.execute("CREATE OR REPLACE TABLE mart.dim_product AS SELECT * FROM df")
        
        # 5. Verify and Close
        row_count = conn.execute("SELECT count(*) FROM mart.dim_product").fetchone()[0]
        conn.close()
        
        return {"status": "exported", "rows": row_count, "path": DUCKDB_PATH}

    export_dim_product()

export_to_duckdb()