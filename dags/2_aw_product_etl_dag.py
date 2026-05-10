import time
from datetime import datetime
from airflow.decorators import dag, task
from airflow.utils.task_group import TaskGroup
from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
import pandas as pd

# --- CONSTANTS ---
SRC_CONN_ID = "sqlserver"
CONN_ID = "sqlstaging" 

@dag(
    dag_id="2_aw_product_etl_dag_v3",
    schedule="0 9 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["product_model", "airflow3"],
)
def product_etl():

    # --- EXTRACT TASKS ---
    @task()
    def get_src_tables():
        hook = MsSqlHook(mssql_conn_id=SRC_CONN_ID)
        sql = """ 
            SELECT t.TABLE_NAME as table_name  
            FROM INFORMATION_SCHEMA.TABLES t 
            WHERE TABLE_TYPE='BASE TABLE' 
            AND t.TABLE_NAME in ('Product','ProductSubcategory','ProductCategory') 
        """
        df = hook.get_pandas_df(sql)
        return df.to_dict("list") # Using 'list' orientation for easier iteration

    @task()
    def load_src_data(tbl_dict: dict):
        hook = MsSqlHook(mssql_conn_id=CONN_ID)
        engine = hook.get_sqlalchemy_engine()
        
        all_tbl_names = tbl_dict["table_name"]
        start_time = time.time()

        for table in all_tbl_names:
            sql = f"SELECT * FROM AdventureWorks.Production.{table}"
            df = hook.get_pandas_df(sql)
            
            # Using schema 'dbo' and prefixing with src_
            df.to_sql(f"src_{table}", engine, schema="raw", if_exists="replace", index=False)
            print(f"Imported {len(df)} rows for {table}")
            
        print(f"Done. {round(time.time() - start_time, 2)} total seconds elapsed")
        return all_tbl_names

    # --- TRANSFORMATION TASKS ---
    @task()
    def transform_srcProduct():
        hook = MsSqlHook(mssql_conn_id=CONN_ID)
        engine = hook.get_sqlalchemy_engine()

        pdf = pd.read_sql_query('SELECT * FROM AWStaging.raw.src_Product', engine)
        
        cols = [
            "ProductID", "ProductSubcategoryID", "WeightUnitMeasureCode",
            "SizeUnitMeasureCode", "Name", "StandardCost",
            "FinishedGoodsFlag", "Color", "ListPrice", "Size",
            "Weight", "DaysToManufacture", "ProductLine", "Class"
        ]
        revised = pdf[cols].copy()
        
        # Modern Pandas fillna (avoiding inplace=True)
        revised["WeightUnitMeasureCode"] = revised["WeightUnitMeasureCode"].fillna("0")
        revised["SizeUnitMeasureCode"] = revised["SizeUnitMeasureCode"].fillna("0")
        revised["StandardCost"] = revised["StandardCost"].fillna(0)
        revised["ListPrice"] = revised["ListPrice"].fillna(0)
        revised["ProductLine"] = revised["ProductLine"].fillna("NA")
        revised["Class"] = revised["Class"].fillna("NA")
        revised["Size"] = revised["Size"].fillna("NA")
        revised["Weight"] = revised["Weight"].fillna(0)

        revised = revised.rename(columns={"Name": "ProductName", "Class": "ProductClass"})
        revised.to_sql("stg_DimProduct", engine, schema="stg", if_exists="replace", index=False)
        return "Success"

    @task()
    def transform_srcProductSubcategory():
        hook = MsSqlHook(mssql_conn_id=CONN_ID)
        engine = hook.get_sqlalchemy_engine()

        pdf = pd.read_sql_query('SELECT * FROM AWStaging.raw.src_ProductSubcategory', engine)
        revised = pdf[["ProductSubcategoryID", "Name", "ProductCategoryID"]].copy()
        revised = revised.rename(columns={"Name": "ProductSubcategoryName"})
        
        revised.to_sql("stg_DimProductSubcategory", engine, schema="stg", if_exists="replace", index=False)
        return "Success"

    @task()
    def transform_srcProductCategory():
        hook = MsSqlHook(mssql_conn_id=CONN_ID)
        engine = hook.get_sqlalchemy_engine()

        pdf = pd.read_sql_query('SELECT * FROM AWStaging.raw.src_ProductCategory', engine)
        revised = pdf[["ProductCategoryID", "Name"]].copy()
        revised = revised.rename(columns={"Name": "ProductCategoryName"})
        
        revised.to_sql("stg_DimProductCategory", engine, schema="stg", if_exists="replace", index=False)
        return "Success"

    # --- LOAD TASK ---
    @task()
    def prdProduct_model():
        hook = MsSqlHook(mssql_conn_id=CONN_ID)
        engine = hook.get_sqlalchemy_engine()

        pc = pd.read_sql_query('SELECT * FROM AWStaging.stg.stg_DimProductCategory', engine)
        ps = pd.read_sql_query('SELECT * FROM AWStaging.stg.stg_DimProductSubcategory', engine)
        p = pd.read_sql_query('SELECT * FROM AWStaging.stg.stg_DimProduct', engine)
        
        # Join hierarchy
        merged = p.merge(ps, on="ProductSubcategoryID").merge(pc, on="ProductCategoryID")
        merged.to_sql("prd_DimProduct", engine, schema="stg", if_exists="replace", index=False)
        return "Model Loaded"

    # --- DAG STRUCTURE ---

    # 1. Initialization Task (Airflow 3 Operator)
    setup_db = SQLExecuteQueryOperator(
        task_id="setup_staging_tables",
        conn_id=CONN_ID,
        sql="""
            IF NOT EXISTS (SELECT * FROM sys.databases WHERE name = 'AWStaging') CREATE DATABASE AWStaging;
            -- Other DDL logic here
        """
    )

    with TaskGroup("extract_and_load") as extract_load_group:
        tbls = get_src_tables()
        load_dim = load_src_data(tbls)
        tbls >> load_dim

    with TaskGroup("transform_staged_data") as transform_group:
        t1 = transform_srcProduct()
        t2 = transform_srcProductSubcategory()
        t3 = transform_srcProductCategory()
        [t1, t2, t3] # Parallel execution

    with TaskGroup("final_model_load") as model_group:
        prdProduct_model()

    # Define Top-Level Dependencies
    setup_db >> extract_load_group >> transform_group >> model_group

# Instantiate the DAG
product_etl()