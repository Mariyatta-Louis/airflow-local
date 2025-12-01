from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timedelta
import pandas as pd
import psycopg2
import boto3
import os
import numpy as np

# ---------------- AWS + RDS CONFIG ----------------
AWS_ACCESS_KEY_ID = os.getenv('AWS_ACCESS_KEY_ID')
AWS_SECRET_ACCESS_KEY = os.getenv('AWS_SECRET_ACCESS_KEY')
AWS_REGION = os.getenv('AWS_REGION', 'us-east-1')
S3_BUCKET = os.getenv('S3_BUCKET', "titan-test-airflow")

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
# 1. Extract files from S3 to /tmp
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
# 2. Dynamic table creation + loading
# ----------------------------------------------------
def create_and_load_tables(**kwargs):

    conn = psycopg2.connect(
        host=PG_HOST,
        database=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
        port=PG_PORT
    )
    cur = conn.cursor()

    for file_name in files_to_process:
        print(f"\nProcessing {file_name}")
        local_path = f"/tmp/{file_name}"
        df = pd.read_excel(local_path, engine="openpyxl")

        # Determine table
        table_name = (
            "memberdata" if "MemberDetailedProfile" in file_name else
            "transactionsdata" if "DetailedTransaction" in file_name else
            "campaigndata"
        )

        # Normalize columns
        if table_name in ("memberdata", "transactionsdata"):
            df.columns = df.columns.str.strip().str.lower()
        elif table_name == "campaigndata":
            df.columns = (
                df.columns.str.strip()
                .str.replace(" ", "_", regex=False)
                .str.replace("[^a-zA-Z0-9_]", "", regex=True)
            )

        # Clean NULLs
        df = df.where(pd.notnull(df), None)

        # Convert datetime columns
        for col in df.columns:
            if pd.api.types.is_datetime64_any_dtype(df[col]):
                df[col] = pd.to_datetime(df[col], errors="coerce")
                df[col] = df[col].apply(lambda x: x.to_pydatetime() if pd.notnull(x) else None)

        # Numeric conversions
        int_cols = ["qty", "shopping_amount", "eligible_amount", "earn", "spent"]
        numeric_cols = int_cols + ["discountheader"]

        for col in numeric_cols:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)
                if col in int_cols:
                    df[col] = df[col].round(0).astype("int64")

        df = df.convert_dtypes()

        # ----------- DYNAMIC TABLE CREATION WITH SERIAL ID ----------
        col_defs = ['"id" SERIAL PRIMARY KEY']  # add id first

        for col, dtype in df.dtypes.items():
            d = str(dtype)
            if d.startswith("Int") or "int" in d:
                pg = "BIGINT"
            elif d.startswith("Float") or "float" in d:
                pg = "DOUBLE PRECISION"
            elif "datetime" in d:
                pg = "TIMESTAMP"
            else:
                pg = "TEXT"

            col_defs.append(f'"{col}" {pg}')

        # recreate table
        #cur.execute(f"DROP TABLE IF EXISTS {table_name};")
        cur.execute(f"CREATE TABLE IF NOT EXISTS {table_name} ({','.join(col_defs)});")
        conn.commit()

        print(f"Created table {table_name} with SERIAL ID")


        # ---------------- ADD INDEXES AFTER TABLE CREATION ----------------
        if table_name == "memberdata":
            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_member_cardno 
                ON public.memberdata (card_no);
            """)

        if table_name == "transactionsdata":
            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_trans_cardno_date 
                ON public.transactionsdata (cardno, invoice_date);
            """)
            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_trans_store_month 
                ON public.transactionsdata (storecode, invoice_date);
            """)
            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_trans_campaignname 
                ON public.transactionsdata (campaignname);
            """)

        conn.commit()
        print(f"Indexes created for {table_name}")

        # ---------------- DATA LOAD (COPY) ----------------

                # SAVE CSV & COPY
        csv_path = f"/tmp/{table_name}.csv"
        df.to_csv(csv_path, index=False)

        with open(csv_path, "r", encoding="utf-8") as f:
            quoted_cols = ','.join([f'"{c}"' for c in df.columns])  # quoting column names
            cur.copy_expert(
                f"COPY {table_name} ({quoted_cols}) FROM STDIN WITH CSV HEADER",
                f
            )

        conn.commit()


        print(f"Inserted {len(df)} rows into {table_name}")

    cur.close()
    conn.close()


# ----------------------------------------------------
# 3. Dummy consolidated table
# ----------------------------------------------------
def create_dummy_consolidated(**kwargs):
    conn = psycopg2.connect(
        host=PG_HOST, database=PG_DB,
        user=PG_USER, password=PG_PASSWORD, port=PG_PORT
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
    print("Created consolidated table")

# ----------------------------------------------------
# DAG DEFINITION
# ----------------------------------------------------
default_args = {
    "owner": "airflow",
    "retries": 0,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="s3_to_rds_dynamic",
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
