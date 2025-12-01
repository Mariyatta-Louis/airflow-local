"""
Airflow DAG: Read Excel from S3 using boto3 and pandas
------------------------------------------------------
Task 1: Read an Excel file from S3 into a pandas DataFrame

Setup:
- Create an Airflow Connection (type: Amazon Web Services) named 'aws_default'
  or replace with explicit credentials (not recommended for production).
- Adjust the bucket_name and file_key variables as needed.

Later, you can chain tasks:
  - Transform data
  - Load into RDS (PostgreSQL)
"""

from __future__ import annotations
from datetime import datetime, timedelta
import pandas as pd
import boto3
import os
from io import BytesIO

from airflow import DAG
from airflow.decorators import task

# --- Configuration (you can move these to Airflow Variables or Connections) ---
# --- Configuration (you can move these to Airflow Variables or Connections) ---
aws_access_key_id = os.getenv('AWS_ACCESS_KEY_ID')
aws_secret_access_key = os.getenv('AWS_SECRET_ACCESS_KEY')
region_name = os.getenv('AWS_REGION', 'ap-southeast-2')
bucket_name = os.getenv('S3_BUCKET', 'titan-airflow-test')
file_key = 'MemberDetailedProfile till 24-10-2025.xlsx'


# --- Default DAG args ---
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


# --- DAG Definition ---
with DAG(
    dag_id='s3_excel_reader_dag',
    description='Reads Excel from S3 and prints the first few rows',
    default_args=default_args,
    schedule=None,  # ✅ NEW PARAM in Airflow 3.x
    start_date=datetime(2025, 11, 10),
    catchup=False,
    tags=['s3', 'excel', 'boto3', 'etl'],
) as dag:


    @task(task_id="read_excel_from_s3")
    def read_excel_from_s3():
        """Reads Excel file from S3 into a pandas DataFrame."""
        # Initialize S3 client
        s3 = boto3.client(
            's3',
            aws_access_key_id=aws_access_key_id,
            aws_secret_access_key=aws_secret_access_key,
            region_name=region_name
        )

        # Download Excel file
        response = s3.get_object(Bucket=bucket_name, Key=file_key)
        excel_data = response['Body'].read()

        # Load into pandas
        df = pd.read_excel(BytesIO(excel_data))
        print("✅ Excel file loaded successfully!")
        print(df.head())

        # Optionally, save or push XCom
        return f"Loaded {len(df)} rows from {bucket_name}/{file_key}"

    # Add more tasks here (e.g., transform_data >> load_to_rds)

    read_excel_from_s3()
