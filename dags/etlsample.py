from airflow import DAG
from airflow.operators.python import PythonOperator

import boto3
import psycopg2
import pandas as pd
import io
import os
from datetime import datetime


# -------------------------------
# DIRECT AWS CREDENTIALS
# -------------------------------
AWS_ACCESS_KEY_ID = os.getenv('AWS_ACCESS_KEY_ID')
AWS_SECRET_ACCESS_KEY = os.getenv('AWS_SECRET_ACCESS_KEY')
AWS_REGION = os.getenv('AWS_REGION', "us-east-2")

# -------------------------------
# S3 DETAILS
# -------------------------------
RAW_BUCKET = os.getenv('RAW_BUCKET', "titan-airflow-test")
RAW_KEY = "memberdata.xlsx"

# -------------------------------
# RDS POSTGRES DETAILS
# -------------------------------
PG_HOST = os.getenv('PG_HOST', "titan-database-1.chkeu0qa25jq.us-east-1.rds.amazonaws.com")
PG_DB = os.getenv('PG_DB', "airflowtest")
PG_USER = os.getenv('PG_USER', "postgres")
PG_PASSWORD = os.getenv('PG_PASSWORD')
PG_PORT = os.getenv('PG_PORT', 5432)

# -------------------------------
# Target Table
# -------------------------------
TARGET_TABLE = "consolidated_table"   # change as needed
TEMP_FILE = "/tmp/extracted.xlsx"   # <--- LOCAL TEMP FILE


def extract_from_s3(**context):
    """
    Download Excel and save locally so XCom isn't used.
    """
    s3 = boto3.client(
        "s3",
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
        region_name=AWS_REGION
    )

    print("Downloading Excel from S3...")
    obj = s3.get_object(Bucket=RAW_BUCKET, Key=RAW_KEY)
    data = obj["Body"].read()

    # Save file locally
    with open(TEMP_FILE, "wb") as f:
        f.write(data)

    print(f"Saved file: {TEMP_FILE}")


def load_to_rds(**context):
    """
    Read temp Excel file and load data into Postgres.
    """
    print("Reading Excel from temp file...")
    df = pd.read_excel(TEMP_FILE)

    print(f"Rows to insert: {len(df)}")

    conn = psycopg2.connect(
        host=PG_HOST,
        database=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
        port=PG_PORT
    )
    cur = conn.cursor()
    # Dynamically build insert query
    cols = list(df.columns)
    col_names = ", ".join(cols)
    placeholders = ", ".join(["%s"] * len(cols))

    query = f"INSERT INTO {TARGET_TABLE} ({col_names}) VALUES ({placeholders})"

    print("Inserting data...")
    for _, row in df.iterrows():
        cur.execute(query, tuple(row.values))

    conn.commit()
    cur.close()
    conn.close()

    print("Data load complete!")


with DAG(
    dag_id="s3_to_rds_direct_load_v2",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False
):
    extract_task = PythonOperator(
        task_id="extract_task",
        python_callable=extract_from_s3
    )

    load_task = PythonOperator(
        task_id="load_task",
        python_callable=load_to_rds
    )

    extract_task >> load_task