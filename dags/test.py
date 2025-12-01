from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timedelta
import pandas as pd
import psycopg2
import boto3
import os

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

# -------- REQUIRED COLUMN LISTS (MATCH BACKEND CONSTANTS) --------
MEMBERS_REQUIRED_COLS = [
    "enrollmentdate", "enrollmentchannelcode", "enrollmentstorecode", "card_no",
    "firstname", "lastname", "gender", "dob", "maritalstatus", "spousedob",
    "anniversary", "mobilenumber", "email", "city", "state", "pincode",
    "interestedinprogramcommunication", "purchasedfor", "mothertongue", "nri",
    "profession", "festivalscelebrate", "buyingoccasionforjewellary", "children1dob",
    "children2dob", "children3dob", "tiername", "pointbalance",
    "interestedinspecialoffers", "whowearspectacles",
    "ltv_shoppingamount", "ltv_eligibleamount",
    "campaigncode", "enrolledcampaigncode", "birthdayanniversarygreeting"
]

TRANSACTION_REQUIRED_COLS = [
    "transactionid", "oldloyaltyid", "cardno", "tiername",
    "rewardpostingdate", "invoice_no", "invoice_date", "channel",
    "category", "brand", "qty", "storecode", "campaignname",
    "currencysymbol", "shopping_amount", "eligible_amount", "earn",
    "spent", "remarkstype", "remarks", "discountheader",
    "earned_invoicedate", "earned_invoicenumber",
    "earned_channel", "earned_outlet", "earned_lineitemnumber"
]

CAMPAIGN_REQUIRED_COLS = [
    "Sl_No", "Region", "Campaign_Name", "Brand", "Channel",
    "Customer_cut", "Other_Details", "Deployment_date", "Month",
    "Status", "Overall", "Target_Count", "Buyers", "Sale_Value",
    "ATS", "Conversion", "Unnamed_16", "Control_Count", "Buyers1",
    "Sale_Value1", "ATS1", "Conversion1", "lift_",
    "Incremental_rev", "Conversion_to_AED", "Conversion_to_USD"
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
        local_path = f"/tmp/{file_name}"
        s3.download_file(S3_BUCKET, file_name, local_path)
        print(f"Downloaded: {file_name} -> {local_path}")

# ----------------------------------------------------
# 2. Ensure tables exist with correct schema
# ----------------------------------------------------
def ensure_tables(cur):
    # memberdata
    cur.execute("""
        CREATE TABLE IF NOT EXISTS memberdata(
            id SERIAL NOT NULL,
            enrollmentdate date,
            enrollmentchannelcode text,
            enrollmentstorecode text,
            card_no text,
            firstname text,
            lastname text,
            gender text,
            dob date,
            maritalstatus text,
            spousedob date,
            anniversary date,
            mobilenumber text,
            email text,
            city text,
            state text,
            pincode text,
            interestedinprogramcommunication text,
            purchasedfor text,
            mothertongue text,
            nri text,
            profession text,
            festivalscelebrate text,
            buyingoccasionforjewellary text,
            children1dob date,
            children2dob date,
            children3dob date,
            tiername text,
            pointbalance numeric(15,2),
            interestedinspecialoffers text,
            whowearspectacles text,
            ltv_shoppingamount numeric(15,2),
            ltv_eligibleamount numeric(15,2),
            campaigncode text,
            enrolledcampaigncode text,
            birthdayanniversarygreeting text,
            PRIMARY KEY(id)
        );
    """)
    cur.execute("""
        CREATE INDEX IF NOT EXISTS idx_member_cardno 
        ON public.memberdata (card_no);
    """)

    # transactionsdata
    cur.execute("""
        CREATE TABLE IF NOT EXISTS transactionsdata(
            id SERIAL NOT NULL,
            transactionid text,
            oldloyaltyid text,
            cardno text,
            tiername text,
            rewardpostingdate date,
            invoice_no varchar,
            invoice_date date,
            channel text,
            category text,
            brand text,
            qty bigint,
            storecode text,
            campaignname text,
            currencysymbol text,
            shopping_amount numeric(15,3),
            eligible_amount numeric(15,4),
            earn numeric(15,4),
            spent numeric(15,4),
            remarkstype text,
            remarks text,
            discountheader numeric(15,5),
            earned_invoicedate date,
            earned_invoicenumber varchar,
            earned_channel text,
            earned_outlet text,
            earned_lineitemnumber numeric(15,5),
            PRIMARY KEY(id)
        );
    """)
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

    # campaigndata (note quoted mixed-case columns)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS campaigndata(
            id SERIAL NOT NULL,
            "Sl_No" double precision,
            "Region" text,
            "Campaign_Name" text,
            "Brand" text,
            "Channel" text,
            "Customer_cut" text,
            "Other_Details" text,
            "Deployment_date" text,
            "Month" text,
            "Status" text,
            "Overall" text,
            "Target_Count" text,
            "Buyers" text,
            "Sale_Value" text,
            "ATS" text,
            "Conversion" text,
            "Unnamed_16" text,
            "Control_Count" text,
            "Buyers1" text,
            "Sale_Value1" text,
            "ATS1" text,
            "Conversion1" text,
            lift_ text,
            "Incremental_rev" text,
            "Conversion_to_AED" text,
            "Conversion_to_USD" text,
            PRIMARY KEY(id)
        );
    """)

# ----------------------------------------------------
# 3. Dynamic loading with FIXED schemas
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

    # Make sure tables + indexes exist with correct types
    ensure_tables(cur)
    conn.commit()

    for file_name in files_to_process:
        print(f"\nProcessing {file_name}")
        local_path = f"/tmp/{file_name}"
        df = pd.read_excel(local_path, engine="openpyxl")

        # Determine table
        if "MemberDetailedProfile" in file_name:
            table_name = "memberdata"
        elif "DetailedTransaction" in file_name:
            table_name = "transactionsdata"
        else:
            table_name = "campaigndata"

        # ---------------- MEMBERDATA ----------------
        if table_name == "memberdata":
            df.columns = df.columns.str.strip().str.lower()

            missing = set(MEMBERS_REQUIRED_COLS) - set(df.columns)
            if missing:
                raise Exception(f"Missing member columns in {file_name}: {missing}")

            df = df[MEMBERS_REQUIRED_COLS]

            # Date columns -> yyyy-mm-dd
            date_cols = [
                "enrollmentdate", "dob", "spousedob", "anniversary",
                "children1dob", "children2dob", "children3dob"
            ]
            for col in date_cols:
                if col in df.columns:
                    df[col] = pd.to_datetime(df[col], errors="coerce").dt.date

            # Numeric columns as numeric(15,2)
            num_cols = ["pointbalance", "ltv_shoppingamount", "ltv_eligibleamount"]
            for col in num_cols:
                if col in df.columns:
                    df[col] = pd.to_numeric(df[col], errors="coerce")

        # ---------------- TRANSACTIONSDATA ----------------
        elif table_name == "transactionsdata":
            df.columns = df.columns.str.strip().str.lower()

            missing = set(TRANSACTION_REQUIRED_COLS) - set(df.columns)
            if missing:
                raise Exception(f"Missing transaction columns in {file_name}: {missing}")

            df = df[TRANSACTION_REQUIRED_COLS]

            # Date columns
            date_cols = ["rewardpostingdate", "invoice_date", "earned_invoicedate"]
            for col in date_cols:
                if col in df.columns:
                    df[col] = pd.to_datetime(df[col], errors="coerce").dt.date

            # Numeric handling (similar to your colleague)
            int_cols = ["qty", "shopping_amount", "eligible_amount", "earn", "spent"]
            numeric_cols = int_cols + ["discountheader", "earned_lineitemnumber"]

            for col in numeric_cols:
                if col in df.columns:
                    df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)
                    if col in int_cols:
                        df[col] = df[col].round(0).astype("int64")

        # ---------------- CAMPAIGNDATA ----------------
        elif table_name == "campaigndata":
            # Clean header: spaces -> _, remove non-alnum
            df.columns = (
                df.columns.str.strip()
                .str.replace(" ", "_", regex=False)
                .str.replace("[^a-zA-Z0-9_]", "", regex=True)
            )

            missing = set(CAMPAIGN_REQUIRED_COLS) - set(df.columns)
            if missing:
                raise Exception(f"Missing campaign columns in {file_name}: {missing}")

            df = df[CAMPAIGN_REQUIRED_COLS]

            # Sl_No as float (double precision)
            if "Sl_No" in df.columns:
                df["Sl_No"] = pd.to_numeric(df["Sl_No"], errors="coerce")

        # Replace NaNs with empty string so COPY + NULL '' works
        df = df.where(pd.notnull(df), "")

        # ---------------- DATA LOAD (COPY) ----------------
        csv_path = f"/tmp/{table_name}.csv"
        df.to_csv(csv_path, index=False)

        with open(csv_path, "r", encoding="utf-8") as f:
            # Column list for COPY – no 'id', SERIAL will populate
            quoted_cols = ','.join([f'"{c}"' for c in df.columns])
            copy_sql = (
                f"COPY {table_name} ({quoted_cols}) "
                f"FROM STDIN WITH (FORMAT csv, HEADER true, NULL '')"
            )
            cur.copy_expert(copy_sql, f)

        conn.commit()
        print(f"Inserted {len(df)} rows into {table_name}")

    cur.close()
    conn.close()


# ----------------------------------------------------
# 4. Dummy consolidated table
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
    dag_id="s3_to_rds_test",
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
