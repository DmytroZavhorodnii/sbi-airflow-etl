from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from datetime import datetime, timedelta

# List of tables to migrate
TABLES_TO_MOVE = [
    "Product",
    "ProductSubcategory",
    "ProductCategory"
]

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    '3_1_mssql_production_to_staging',
    default_args=default_args,
    description='Move Production data to Staging database',
    schedule=timedelta(days=1),
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['production', 'staging'],
) as dag:

    init_db = SQLExecuteQueryOperator(
        task_id='init_staging_infrastructure',
        conn_id='sqlstaging',
        sql="""
            -- Create Schema for extracted raw data
            IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'raw')
            BEGIN
                EXEC('CREATE SCHEMA raw')
            END;

            -- Create Schema for staging data
            IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'stg')
            BEGIN
                EXEC('CREATE SCHEMA stg')
            END;

             -- Create Schema for final transformed data
            IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'dim')
            BEGIN
                EXEC('CREATE SCHEMA dim')
            END;

            -- Create mirror tables in dbo if they don't exist
            -- We use 'SELECT TOP 0' to clone the structure from AdventureWorks
            IF OBJECT_ID('raw.Product', 'U') IS NULL
                SELECT TOP 0 * INTO AWStaging.raw.Product FROM AdventureWorks.Production.Product WHERE 1=0;

            IF OBJECT_ID('raw.ProductSubcategory', 'U') IS NULL
                SELECT TOP 0 * INTO AWStaging.raw.ProductSubcategory FROM AdventureWorks.Production.ProductSubcategory WHERE 1=0;

            IF OBJECT_ID('raw.ProductCategory', 'U') IS NULL
                SELECT TOP 0 * INTO AWStaging.raw.ProductCategory FROM AdventureWorks.Production.ProductCategory WHERE 1=0;      
        """,
        split_statements=True # Essential for handling 'GO' and multiple commands
    )

    truncate_tasks = []
    for table in TABLES_TO_MOVE:
        # 1. Truncate Staging Table
        truncate_staging = SQLExecuteQueryOperator(
            task_id=f'truncate_staging_{table}',
            conn_id='sqlstaging',
            sql=f"IF OBJECT_ID('raw.{table}', 'U') IS NOT NULL \
                    BEGIN \
                        TRUNCATE TABLE raw.{table} \
                    END;"
        )
        truncate_tasks.append(truncate_staging)

    # 2. Insert Data from AdventureWorks to Staging
    # Note: We use fully qualified names [Database].[Schema].[Table]
    move_data = SQLExecuteQueryOperator(
        task_id=f'extract_data',
        conn_id='sqlstaging',
        sql=f"""
            SET IDENTITY_INSERT AWStaging.raw.Product ON;

            INSERT INTO AWStaging.raw.Product (
                ProductID, 
                Name, 
                ProductNumber, 
                MakeFlag, 
                FinishedGoodsFlag, 
                Color, 
                SafetyStockLevel, 
                ReorderPoint, 
                StandardCost, 
                ListPrice, 
                Size, 
                SizeUnitMeasureCode, 
                WeightUnitMeasureCode, 
                Weight, 
                DaysToManufacture, 
                ProductLine, 
                Class, 
                Style, 
                ProductSubcategoryID, 
                ProductModelID, 
                SellStartDate, 
                SellEndDate, 
                DiscontinuedDate, 
                rowguid, 
                ModifiedDate
            )
            SELECT 
                ProductID, 
                Name, 
                ProductNumber, 
                MakeFlag, 
                FinishedGoodsFlag, 
                Color, 
                SafetyStockLevel, 
                ReorderPoint, 
                StandardCost, 
                ListPrice, 
                Size, 
                SizeUnitMeasureCode, 
                WeightUnitMeasureCode, 
                Weight, 
                DaysToManufacture, 
                ProductLine, 
                Class, 
                Style, 
                ProductSubcategoryID, 
                ProductModelID, 
                SellStartDate, 
                SellEndDate, 
                DiscontinuedDate, 
                rowguid, 
                ModifiedDate
            FROM AdventureWorks.Production.Product;

            SET IDENTITY_INSERT AWStaging.raw.Product OFF;

            SET IDENTITY_INSERT AWStaging.raw.ProductCategory ON;

            INSERT INTO AWStaging.raw.ProductCategory (
                ProductCategoryID, 
                Name, 
                rowguid, 
                ModifiedDate
            )
            SELECT 
                ProductCategoryID, 
                Name, 
                rowguid, 
                ModifiedDate
            FROM AdventureWorks.Production.ProductCategory;

            SET IDENTITY_INSERT AWStaging.raw.ProductCategory OFF;

            SET IDENTITY_INSERT AWStaging.raw.ProductSubcategory ON;

            INSERT INTO AWStaging.raw.ProductSubcategory (
                ProductSubcategoryID, 
                ProductCategoryID, 
                Name, 
                rowguid, 
                ModifiedDate
            )
            SELECT 
                ProductSubcategoryID, 
                ProductCategoryID, 
                Name, 
                rowguid, 
                ModifiedDate
            FROM AdventureWorks.Production.ProductSubcategory;

            SET IDENTITY_INSERT AWStaging.raw.ProductSubcategory OFF;
        """,
        split_statements=True
    )

    init_db >> truncate_tasks >> move_data
