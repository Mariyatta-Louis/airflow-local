from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timedelta
import pandas as pd
import psycopg2
import boto3
import os


#aws credentials and S3 bucket
AWS_ACCESS_KEY_ID = os.getenv('AWS_ACCESS_KEY_ID')
AWS_SECRET_ACCESS_KEY = os.getenv('AWS_SECRET_ACCESS_KEY')
AWS_REGION = os.getenv('AWS_REGION', 'us-east-1')
S3_BUCKET = os.getenv('S3_BUCKET', "titan-test-airflow")

# Postgres RDS details
PG_HOST = os.getenv('PG_HOST', "titan-database-1.chkeu0qa25jq.us-east-1.rds.amazonaws.com")
PG_DB = os.getenv('PG_DB', "airflowtest")
PG_USER = os.getenv('PG_USER', "postgres")
PG_PASSWORD = os.getenv('PG_PASSWORD')
PG_PORT = os.getenv('PG_PORT', 5432)

files_to_process = [
    "MemberDetailedProfile till 24-10-2025.xlsx",
    "DetailedTransaction till 24-10-2025.xlsx",
    "Campaign Data - Apr to Sep.xlsx"
]


# ----------------------------------------------------
# 1. Extract files from S3
# ----------------------------------------------------
def extract_files_from_s3(**kwargs):
    s3 = boto3.client(
        "s3",
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
        region_name=AWS_REGION
    )
    for file_name in files_to_process:
        s3.download_file(S3_BUCKET, file_name, f"/tmp/{file_name}")
        print(f"Downloaded: {file_name}")


# ----------------------------------------------------
# 2. Dynamic table create + load
# ----------------------------------------------------
def create_and_load_tables(**kwargs):
    conn = psycopg2.connect(
        host=PG_HOST,
        database=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD
    )
    cur = conn.cursor()

    for file_name in files_to_process:
        print(f"\nProcessing {file_name}")
        local_path = f"/tmp/{file_name}"

        df = pd.read_excel(local_path, engine="openpyxl")

        # Pick table based on filename
        table_name = (
            "memberdata" if "MemberDetailedProfile" in file_name else
            "transactionsdata" if "DetailedTransaction" in file_name else
            "campaigndata"
        )

        # Column cleaning rules
        if table_name in ("memberdata", "transactionsdata"):
            df.columns = df.columns.str.strip().str.lower().str.replace(" ", "")
        elif table_name == "campaigndata":
            df.columns = (
                df.columns.str.strip()
                .str.replace(" ", "_", regex=False)
                .str.replace("[^a-zA-Z0-9_]", "", regex=True)

        
    )
            

        # Convert NaT/NaN to None
        df = df.where(pd.notnull(df), None)

        # Convert datetime columns
        for col in df.columns:
            if pd.api.types.is_datetime64_any_dtype(df[col]):
                df[col] = pd.to_datetime(df[col], errors="coerce")
                df[col] = df[col].apply(lambda x: x.to_pydatetime() if pd.notnull(x) else None)

        print(f"Columns after cleaning: {df.columns.tolist()}")

        # Dynamic column definitions
        col_defs = []
        for col, dtype in df.dtypes.items():
            d = str(dtype)
            if d.startswith("int"):
                pg = "BIGINT"
            elif d.startswith("float"):
                pg = "DOUBLE PRECISION"
            elif "datetime" in d:
                pg = "TIMESTAMP"
            else:
                pg = "TEXT"
            col_defs.append(f"\"{col}\" {pg}") 

        # Create table
        #cur.execute(f"DROP TABLE IF EXISTS {table_name};")
        cur.execute(f"CREATE TABLE IF NOT EXISTS {table_name} ({','.join(col_defs)});")
        conn.commit()
        print(f"Created table {table_name}")

        # Write to CSV file then COPY
        csv_path = f"/tmp/{table_name}.csv"
        df.to_csv(csv_path, index=False)

        with open(csv_path, "r", encoding="utf-8") as f:
            cur.copy_expert(f"COPY {table_name} FROM STDIN WITH CSV HEADER", f)
        conn.commit()

        print(f"Inserted {len(df)} rows into {table_name}")

    cur.close()
    conn.close()


# ----------------------------------------------------
# 3. Dummy consolidated table create
# ----------------------------------------------------
def create_dummy_consolidated(**kwargs):
    conn = psycopg2.connect(
        host=PG_HOST,
        database=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD
    )
    cur = conn.cursor()

    cur.execute("""
    CREATE TABLE IF NOT EXISTS consolidateddata (
        id SERIAL PRIMARY KEY,
        note TEXT
    );
    """)

    conn.commit()
    cur.close()
    conn.close()

    print("Dummy consolidateddata table created successfully.")


# ----------------------------------------------------
# DAG Definition
# ----------------------------------------------------
default_args = {
    "owner": "airflow",
    "retries": 0,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="s3_to_rds_dynamic_multifile",
    start_date=datetime(2025, 11, 25),
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
) as dag:

    extract_task = PythonOperator(
        task_id="extract_files",
        python_callable=extract_files_from_s3,
    )

    load_task = PythonOperator(
        task_id="create_and_load_tables",
        python_callable=create_and_load_tables,
    )

    consolidated_task = PythonOperator(
        task_id="create_dummy_consolidated_table",
        python_callable=create_dummy_consolidated,
    )

    end = EmptyOperator(task_id="end")

    extract_task >> load_task >> consolidated_task >> end
