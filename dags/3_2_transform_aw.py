from airflow.decorators import dag, task
from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from datetime import datetime
import pandas as pd

@dag(
    dag_id='3_2_airflow3_product_transformation',
    start_date=datetime(2025, 1, 1),
    schedule=None,  # Airflow 3 syntax
    catchup=False,
    tags=['transform', 'staging']
)
def product_transform_dag():

    @task()
    def transform_srcProduct():
        # 1. Use MsSqlHook to get connection details
        hook = MsSqlHook(mssql_conn_id="sqlstaging")
        engine = hook.get_sqlalchemy_engine()
       
        # 2. Extract
        pdf = pd.read_sql_query('SELECT * FROM AWStaging.raw.Product', engine)

        # 3. Transform (Selecting specific columns)
        cols_to_keep = [
            "ProductID", "ProductSubcategoryID", "WeightUnitMeasureCode",
            "SizeUnitMeasureCode", "Name", "StandardCost",
            "FinishedGoodsFlag", "Color", "ListPrice", "Size",
            "Weight", "DaysToManufacture", "ProductLine", "Class"
        ]
        revised = pdf[cols_to_keep].copy()

        # 4. Handle Nulls (Airflow 3/Modern Pandas Style)
        # Using fillna without inplace=True to avoid FutureWarning
        revised["WeightUnitMeasureCode"] = revised["WeightUnitMeasureCode"].fillna("0")
        revised["SizeUnitMeasureCode"] = revised["SizeUnitMeasureCode"].fillna("0")
        revised["StandardCost"] = revised["StandardCost"].fillna(0)
        revised["ListPrice"] = revised["ListPrice"].fillna(0)
        revised["ProductLine"] = revised["ProductLine"].fillna("NA")
        revised["Class"] = revised["Class"].fillna("NA")
        revised["Size"] = revised["Size"].fillna("NA")
        revised["Weight"] = revised["Weight"].fillna(0)

        # 5. Rename Columns
        revised = revised.rename(
            columns={
                "Name": "ProductName",
                "Class": "ProductClass",
            }
        )

        # 6. Load
        # Saving into the 'stg' schema we created earlier
        revised.to_sql(
            name="DimProduct_Pandas", 
            con=engine, 
            schema="stg", 
            if_exists="replace", 
            index=False
        )

        return {"status": "success", "rows": len(revised)}

    @task()
    def move_srcProduct():        
        query = """
            SELECT * INTO AWStaging.dim.prd_DimProduct FROM 
            AWStaging.stg.DimProduct_Pandas;
        """
        try:
            hook = MsSqlHook(mssql_conn_id="sqlstaging")
            conn = hook.get_conn()
            cur = conn.cursor()
            cur.execute(query)
            conn.commit()
            return 0
        except Exception as e:
            return 1
    

    # Call the task
    transform_srcProduct() >> move_srcProduct()

# Instantiate the DAG
product_transform_dag()