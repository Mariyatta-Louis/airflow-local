"""
Simple ETL Demo DAG
S3 (raw file) → clean → transform → load to Postgres
"""

from datetime import datetime
import io
import pandas as pd
import os

from airflow import DAG
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator


AWS_CONN_ID = "aws_default"          # Airflow connection
POSTGRES_CONN_ID = "my_postgres"     # Airflow connection
RAW_BUCKET = "titan-airflow-test"    
RAW_KEY = "MemberDetailedProfile till 24-10-2025.xlsx" 


# ------------------- TASK 1 ---------------------------
def extract_from_s3(**context):
    """Download XLSX from S3 and store locally (NO XCOM DATAFRAME!)."""
    s3 = S3Hook(aws_conn_id=AWS_CONN_ID)
    obj = s3.get_key(key=RAW_KEY, bucket_name=RAW_BUCKET)

    data = obj.get()['Body'].read()
    df = pd.read_excel(io.BytesIO(data))
    # Save locally inside the worker container
    path = "/tmp/raw_file.xlsx"
    df.to_excel(path, index=False)
    return path       # small string → safe XCom


# ------------------- TASK 2 ---------------------------
def clean_data(**context):
    ti = context["ti"]
    raw_path = ti.xcom_pull(task_ids="extract_from_s3")

    df = pd.read_excel(raw_path)
    df = df.dropna(how="all")

    cleaned_path = "/tmp/cleaned_file.xlsx"
    df.to_excel(cleaned_path, index=False)

    return cleaned_path


# ------------------- TASK 3 ---------------------------
def transform_data(**context):
    ti = context["ti"]
    cleaned_path = ti.xcom_pull(task_ids="clean_data")

    df = pd.read_excel(cleaned_path)

    # Simple demo transformation
    if "first_name" in df.columns and "last_name" in df.columns:
        df["full_name"] = df["first_name"].astype(str) + " " + df["last_name"].astype(str)

    transformed_path = "/tmp/transformed_file.xlsx"
    df.to_excel(transformed_path, index=False)

    return transformed_path


# ------------------- TASK 4 ---------------------------
def load_to_postgres(**context):
    ti = context["ti"]
    transformed_path = ti.xcom_pull(task_ids="transform_data")

    df = pd.read_excel(transformed_path)

    pg = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

    # Create demo table
    create_sql = """
    CREATE TABLE IF NOT EXISTS demo_consolidated (
        first_name TEXT,
        last_name TEXT,
        full_name TEXT
    );
    """
    pg.run(create_sql)

    engine = pg.get_sqlalchemy_engine()
    df.to_sql("demo_consolidated", engine, if_exists="append", index=False)


# ------------------- DAG ------------------------------
with DAG(
    dag_id="etl_pipeline_demo",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["demo", "etl", "simple"],
) as dag:

    t1 = PythonOperator(
        task_id="extract_from_s3",
        python_callable=extract_from_s3,
    )

    t2 = PythonOperator(
        task_id="clean_data",
        python_callable=clean_data,
    )

    t3 = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data,
    )

    t4 = PythonOperator(
        task_id="load_to_postgres",
        python_callable=load_to_postgres,
    )

    t1 >> t2 >> t3 >> t4
