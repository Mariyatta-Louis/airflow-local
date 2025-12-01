from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
import boto3
import psycopg2
import pandas as pd
import os
from datetime import datetime

# AWS
AWS_ACCESS_KEY_ID = os.getenv('AWS_ACCESS_KEY_ID')
AWS_SECRET_ACCESS_KEY = os.getenv('AWS_SECRET_ACCESS_KEY')
AWS_REGION = os.getenv('AWS_REGION', "us-east-2")

RAW_BUCKET = os.getenv('RAW_BUCKET', "titan-airflow-test")
TEMP_FOLDER = "/tmp/airflow_files/"
os.makedirs(TEMP_FOLDER, exist_ok=True)

FILES_TABLE_MAPPING = {
    "MemberDetailedProfile till 24-10-2025.xlsx": "memberdata",
    "DetailedTransaction till 24-10-2025.xlsx": "transactionsdata",
    "Campaign Data - Apr to Sep.xlsx": "campaigndata"
}

# Postgres
PG_HOST = os.getenv('PG_HOST', "titan-database-1.chkeu0qa25jq.us-east-1.rds.amazonaws.com")
PG_DB = os.getenv('PG_DB', "airflowtest")
PG_USER = os.getenv('PG_USER', "postgres")
PG_PASSWORD = os.getenv('PG_PASSWORD')
PG_PORT = os.getenv('PG_PORT', 5432)

# SQL Create Table Scripts
CREATE_SQL_QUERIES = {
    "memberdata": """CREATE TABLE IF NOT EXISTS memberdata (
        oldloyaltyid text,
        enrollmentdate date,
        enrollmentchannelcode text,
        enrollmentstorecode text,
        card_no text,
        title text,
        firstname text,
        lastname text,
        gender text,
        dob date,
        agegroup text,
        maritalstatus text,
        spousename text,
        spousedob date,
        anniversary date,
        mobilenumber text,
        mobilenumber2 text,
        landlineno text,
        email text,
        address text,
        city text,
        state text,
        pincode text,
        interestedinprogramcommunication text,
        purchasedfor text,
        wearspectacles text,
        buyjewellery text,
        buywatch text,
        mothertongue text,
        nri text,
        profession text,
        workingwith text,
        designation text,
        festivalscelebrate text,
        festivalicelebreate text,
        buyingoccasionforjewellary text,
        children1 text,
        children1name text,
        children1dob date,
        children2 text,
        children2name text,
        children2dob date,
        children3 text,
        children3name text,
        children3dob date,
        wearspectaclesinfamily text,
        wearlensinfamily text,
        reasonforpurchasespectacle text,
        buyspectacles text,
        author text,
        actor text,
        singer text,
        sportsperson text,
        hobbies text,
        tiername text,
        pointbalance text,
        hotlistedcard text,
        dndregisteredsms text,
        dndregisteredcall text,
        validemailid text,
        validaddress text,
        interestedinspecialoffers text,
        enrollmentsource text,
        shoppingexperience text,
        staffhelped text,
        visitagain text,
        recommendfriend text,
        receiveaccountrelatedcomm text,
        receiveproductrelatedcomm text,
        receivesurveysfeedbackscomm text,
        frequencyofcomm text,
        receivesuggetionfeedbacksurveycomm text,
        musician text,
        artists text,
        food text,
        dancers text,
        memberstatus text,
        createdbygroupname text,
        updatedbygroupname text,
        firstprofileupdatedby text,
        firstprofileupdateddate date,
        lastprofileupdatedby text,
        lastprofileupdateddate date,
        datacapturedthrough text,
        whowearspectacles text,
        self text,
        spouse text,
        parents text,
        children text,
        sparespectacle text,
        adventure text,
        cricket text,
        carmotors text,
        football text,
        swimming text,
        tennis text,
        water text,
        golf text,
        sportsothers text,
        art text,
        cinema text,
        music text,
        culinary text,
        reading text,
        photography text,
        socialnetworking text,
        theatre text,
        yoga text,
        healthwellness text,
        hobbiesothers text,
        termsandconditions text,
        publicprivatesector text,
        fbsocialmediaid text,
        fbfirstname text,
        fblastname text,
        fbgender text,
        fblocale text,
        fbfullname text,
        fbprofilelink text,
        fbstatus text,
        fbdateofbirth date,
        fbassociatedemailid text,
        fbeducation text,
        fbreligion text,
        fblanguages text,
        fbrelationshipstatus text,
        fbtimezone text,
        fbwork text,
        fbbio text,
        fbindustry text,
        twsocialmediaid text,
        twfirstname text,
        twlastname text,
        twgender text,
        twlocale text,
        twfullname text,
        twprofilelink text,
        twstatus text,
        twdateofbirth date,
        twassociatedemailid text,
        tweducation text,
        twreligion text,
        twlanguages text,
        twrelationshipstatus text,
        twtimezone text,
        twwork text,
        twbio text,
        twindustry text,
        lisocialmediaid text,
        lifirstname text,
        lilastname text,
        ligender text,
        lilocale text,
        lifullname text,
        liprofilelink text,
        listatus text,
        lidateofbirth date,
        liassociatedemailid text,
        lieducation text,
        lireligion text,
        lilanguages text,
        lirelationshipstatus text,
        litimezone text,
        liwork text,
        libio text,
        libio1 text,
        liindustry text,
        email_status text,
        mobilestatus text,
        alternateemail text,
        country text,
        ltv_shoppingamount numeric,
        ltv_eligibleamount numeric,
        campaigncode text,
        enrolledcampaigncode text,
        sms text,
        emailstatus1 text,
        call text,
        whatsapp text,
        accountsignup text,
        marketingcommunications text,
        encirclerewards text,
        feedbacksurveys text,
        shoppingexperiencestatus text,
        customeranalyticsinsights text,
        birthdayanniversarygreeting text
    );
    CREATE INDEX IF NOT EXISTS idx_member_cardno ON public.memberdata (card_no);""",
    "transactionsdata": """CREATE TABLE IF NOT EXISTS transactionsdata(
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
CREATE INDEX IF NOT EXISTS idx_trans_cardno_date ON public.transactionsdata USING btree (cardno, invoice_date);
CREATE INDEX IF NOT EXISTS idx_trans_store_month ON public.transactionsdata USING btree (storecode, invoice_date);
CREATE INDEX IF NOT EXISTS idx_trans_campaignname ON public.transactionsdata USING btree (campaignname);""",
    "campaigndata": """CREATE TABLE IF NOT EXISTS campaigndata(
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
);"""
}

CONSOLIDATED_SQL = """
CREATE TABLE IF NOT EXISTS test (
    id SERIAL PRIMARY KEY,
    customerid text,
    transactionid text,
    campaignname text
);
"""


def extract_files(**context):
    s3 = boto3.client(
        "s3",
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
        region_name=AWS_REGION,
    )

    for filename in FILES_TABLE_MAPPING.keys():
        print(f"Downloading file: {filename}")
        obj = s3.get_object(Bucket=RAW_BUCKET, Key=filename)
        file_path = os.path.join(TEMP_FOLDER, filename)
        with open(file_path, "wb") as f:
            f.write(obj["Body"].read())
        print(f"Saved: {file_path}")


def create_tables(**context):
    conn = psycopg2.connect(
        host=PG_HOST, database=PG_DB, user=PG_USER, password=PG_PASSWORD, port=PG_PORT
    )
    cur = conn.cursor()

    for table, sql in CREATE_SQL_QUERIES.items():
        print(f"Creating table: {table}")
        cur.execute(sql)

    conn.commit()
    cur.close()
    conn.close()

def load_data(**context):
    conn = psycopg2.connect(
        host=PG_HOST, database=PG_DB, user=PG_USER, password=PG_PASSWORD, port=PG_PORT
    )
    cur = conn.cursor()

    for filename, table in FILES_TABLE_MAPPING.items():
        path = os.path.join(TEMP_FOLDER, filename)
        print(f"Loading {filename} into {table}")
        df = pd.read_excel(path)

        # Normalize column names
        df.columns = df.columns.str.lower().str.replace(" ", "_")

        # Convert datetime columns properly first
        for col in df.columns:
            if pd.api.types.is_datetime64_any_dtype(df[col]):
                df[col] = df[col].dt.date

        # Replace NaN / NaT with None
        df = df.astype(object).where(pd.notnull(df), None)

        columns = list(df.columns)
        col_str = ", ".join(columns)
        placeholders = ", ".join(["%s"] * len(columns))
        query = f"INSERT INTO {table} ({col_str}) VALUES ({placeholders})"

        for _, row in df.iterrows():
            cur.execute(query, tuple(row.values))

        conn.commit()
        print(f"Inserted {len(df)} rows into {table}")

    cur.close()
    conn.close()





def create_consolidated(**context):
    conn = psycopg2.connect(
        host=PG_HOST, database=PG_DB, user=PG_USER, password=PG_PASSWORD, port=PG_PORT
    )
    cur = conn.cursor()
    print("Creating consolidateddata table if not exists")
    cur.execute(CONSOLIDATED_SQL)
    conn.commit()
    cur.close()
    conn.close()


with DAG(
    dag_id="s3_to_rds_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
) as dag:

    extract_task = PythonOperator(
        task_id="extract_data",
        python_callable=extract_files
    )

    create_tables_task = PythonOperator(
        task_id="create_main_tables",
        python_callable=create_tables
    )

    load_data_task = PythonOperator(
        task_id="load_data_into_tables",
        python_callable=load_data
    )

    create_consolidated_table = PythonOperator(
        task_id="create_consolidateddata",
        python_callable=create_consolidated
    )

    # Task Flow
    extract_task >> create_tables_task >> load_data_task >> create_consolidated_table
