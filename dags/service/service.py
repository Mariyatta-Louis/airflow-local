import os
import glob
import datetime

import pandas as pd
from sqlalchemy import create_engine, text, inspect
from sqlalchemy.engine import URL


# -------------------------------------------------------------------
# DATABASE CONNECTION (RDS)
# -------------------------------------------------------------------
PG_HOST = os.getenv('PG_HOST', "titan-database-1.chkeu0qa25jq.us-east-1.rds.amazonaws.com")
PG_DB = os.getenv('PG_DB', "airflowtest")
PG_USER = os.getenv('PG_USER', "postgres")
PG_PASSWORD = os.getenv('PG_PASSWORD')
PG_PORT = os.getenv('PG_PORT', 5432)


def get_db_engine():
    url = URL.create(
        drivername="postgresql+psycopg2",
        username=PG_USER,
        password=PG_PASSWORD,
        host=PG_HOST,
        port=PG_PORT,
        database=PG_DB,
    )
    return create_engine(url)

# Global engine used by get_date_range (same pattern as colleague)
engine = get_db_engine()


# -------------------------------------------------------------------
# TABLE CREATION
# -------------------------------------------------------------------
def create_consolidated_table():
    """
    Ensure consolidateddata table exists with your exact schema.
    """
    engine_local = get_db_engine()
    create_sql = """
    CREATE TABLE IF NOT EXISTS consolidateddata(
        id SERIAL PRIMARY KEY,
        "date" DATE,
        newcustomercount BIGINT,
        repeatcustomercount BIGINT,
        newcustomersales NUMERIC(15,5),
        repeatcustomersales NUMERIC(15,5),
        birthdaycustomercount BIGINT,
        anncustomercount BIGINT,
        birthdaycustomersales NUMERIC(15,5),
        annvcustomersales NUMERIC(15,5),
        totalcustomertransactions BIGINT,
        transactedcustomersales NUMERIC(15,5),
        customerbirthdaysperday BIGINT,
        customeranniversariesperday BIGINT,
        enrolledcustomercount BIGINT,
        membersarchived BIGINT,
        crosschannelbuyers BIGINT,
        diamondenthusiasts BIGINT,
        dormantcustomers BIGINT,
        lowpointbalancecustomers BIGINT,
        activecustomers BIGINT,
        campaignsdeployed BIGINT,
        campaigntargetedcount BIGINT,
        campaignbuyers BIGINT,
        campaignincrementalrev NUMERIC(15,5),
        previousmonthbase NUMERIC(15,5),
        campaignchannel TEXT,
        campaignbrand TEXT,
        campaignregion TEXT,
        campaignsalevalue1 NUMERIC,
        campaignconversion1 NUMERIC,
        campaignname VARCHAR(255)
    );
    """
    with engine_local.begin() as conn:
        conn.execute(text(create_sql))


# -------------------------------------------------------------------
# HELPER: DATE RANGE (MATCH COLLEAGUE: DESCENDING)
# -------------------------------------------------------------------
def get_date_range():
    """
    Build continuous date range from 2021-04-01 to max(enrollmentdate, invoice_date),
    sorted in DESCENDING order (same as your colleague's workbook).
    """
    member_df = pd.read_sql("SELECT enrollmentdate FROM memberdata", engine)
    txn_df = pd.read_sql("SELECT invoice_date FROM transactionsdata", engine)

    member_df["enrollmentdate"] = pd.to_datetime(member_df["enrollmentdate"], errors="coerce")
    txn_df["invoice_date"] = pd.to_datetime(txn_df["invoice_date"], errors="coerce")

    member_df = member_df.dropna(subset=["enrollmentdate"])
    txn_df = txn_df.dropna(subset=["invoice_date"])

    db_max_date = max(member_df["enrollmentdate"].max(), txn_df["invoice_date"].max())
    fixed_min_date = pd.to_datetime("2021-04-01")

    min_date = fixed_min_date
    max_date = db_max_date

    # Descending range – to match colleague exactly
    date_range = pd.date_range(start=min_date, end=max_date).sort_values(ascending=False)
    return date_range


# -------------------------------------------------------------------
# HELPER: CLEAN NUMERIC WITH NEGATIVE → 0 (OPTION B)
# -------------------------------------------------------------------
def clean_numeric_series(series):
    """
    Convert to numeric, coerce errors to NaN, replace NaN with 0,
    and force negative values to 0 (Option B).
    """
    s = pd.to_numeric(series, errors="coerce")
    s = s.fillna(0)
    s = s.clip(lower=0)
    return s


# -------------------------------------------------------------------
# METRIC FUNCTIONS
# -------------------------------------------------------------------

# ---------------- New Customer Count ----------------
def get_new_customer_count(engine_local):
    sql = """
    WITH FirstPurchases AS (
        SELECT
            cardno,
            MIN(invoice_date)::date AS first_purchase_date
        FROM transactionsdata
        GROUP BY cardno
    )
    SELECT
        first_purchase_date AS date,
        COUNT(cardno) AS "NewCustomerCount"
    FROM FirstPurchases
    GROUP BY first_purchase_date
    ORDER BY first_purchase_date;
    """
    df = pd.read_sql(sql, engine_local)
    df["date"] = pd.to_datetime(df["date"])
    return df


def get_new_customer_count_full(engine_local, date_range):
    df = get_new_customer_count(engine_local)
    df["date"] = pd.to_datetime(df["date"])
    date_df = pd.DataFrame({"date": pd.to_datetime(date_range)})
    merged = date_df.merge(df, on="date", how="left")
    merged["NewCustomerCount"] = merged["NewCustomerCount"].fillna(0).astype(int)
    merged["date"] = merged["date"].dt.strftime("%d/%m/%Y")
    return merged


# ---------------- Repeat Customer Count ----------------
def get_repeat_customer_count(engine_local):
    txn_df = pd.read_sql("SELECT cardno, invoice_date FROM transactionsdata", engine_local)
    txn_df["invoice_date"] = pd.to_datetime(txn_df["invoice_date"], errors="coerce")
    txn_df = txn_df.dropna(subset=["invoice_date", "cardno"])

    first_purchase = txn_df.groupby("cardno")["invoice_date"].min().reset_index()
    first_purchase.rename(columns={"invoice_date": "first_purchase_date"}, inplace=True)

    txn_df = txn_df.merge(first_purchase, on="cardno", how="left")
    repeat_txns = txn_df[txn_df["invoice_date"] > txn_df["first_purchase_date"]]

    repeat_customer_count = (
        repeat_txns.groupby(repeat_txns["invoice_date"].dt.date)["cardno"]
        .nunique()
        .reset_index()
        .rename(columns={"invoice_date": "date", "cardno": "repeat_customers"})
    )
    repeat_customer_count["date"] = pd.to_datetime(repeat_customer_count["date"])
    return repeat_customer_count


def get_repeat_customer_count_full(engine_local, date_range):
    repeat_customer_count = get_repeat_customer_count(engine_local)
    repeat_customer_count["date"] = pd.to_datetime(repeat_customer_count["date"])
    date_df = pd.DataFrame({"date": pd.to_datetime(date_range)})
    merged = date_df.merge(repeat_customer_count, on="date", how="left").fillna(0)
    merged["repeat_customers"] = merged["repeat_customers"].astype(int)
    merged["date"] = merged["date"].dt.strftime("%d/%m/%Y")
    return merged


# ---------------- New Customer Sales ----------------
def get_new_customer_sales(engine_local):
    txn_df = pd.read_sql(
        "SELECT cardno, invoice_date, eligible_amount FROM transactionsdata",
        engine_local,
    )
    txn_df["invoice_date"] = pd.to_datetime(txn_df["invoice_date"], errors="coerce")
    txn_df["eligible_amount"] = clean_numeric_series(txn_df["eligible_amount"])
    txn_df = txn_df.dropna(subset=["invoice_date", "cardno"])

    first_purchase = txn_df.groupby("cardno")["invoice_date"].min().reset_index()
    first_purchase.rename(columns={"invoice_date": "first_purchase_date"}, inplace=True)

    txn_df = txn_df.merge(first_purchase, on="cardno", how="left")
    new_txns = txn_df[txn_df["invoice_date"] == txn_df["first_purchase_date"]]

    new_customer_sales = (
        new_txns.groupby(new_txns["invoice_date"].dt.date)["eligible_amount"]
        .sum()
        .reset_index()
        .rename(columns={"invoice_date": "date", "eligible_amount": "new_customer_sales"})
    )
    new_customer_sales["date"] = pd.to_datetime(new_customer_sales["date"])
    return new_customer_sales


def get_new_customer_sales_full(engine_local, date_range):
    new_sales = get_new_customer_sales(engine_local)
    date_df = pd.DataFrame({"date": pd.to_datetime(date_range)})
    merged = date_df.merge(new_sales, on="date", how="left")
    merged["new_customer_sales"] = clean_numeric_series(merged["new_customer_sales"])
    merged["date"] = merged["date"].dt.strftime("%d/%m/%Y")
    return merged


# ---------------- Repeat Customer Sales ----------------
def get_repeat_customer_sales(engine_local):
    txn_df = pd.read_sql(
        "SELECT cardno, invoice_date, eligible_amount FROM transactionsdata",
        engine_local,
    )
    txn_df["invoice_date"] = pd.to_datetime(txn_df["invoice_date"], errors="coerce")
    txn_df["eligible_amount"] = clean_numeric_series(txn_df["eligible_amount"])
    txn_df = txn_df.dropna(subset=["invoice_date", "cardno"])

    first_purchase = txn_df.groupby("cardno")["invoice_date"].min().reset_index()
    first_purchase.rename(columns={"invoice_date": "first_purchase_date"}, inplace=True)

    txn_df = txn_df.merge(first_purchase, on="cardno", how="left")
    repeat_txns = txn_df[txn_df["invoice_date"] > txn_df["first_purchase_date"]]

    repeat_customer_sales = (
        repeat_txns.groupby(repeat_txns["invoice_date"].dt.date)["eligible_amount"]
        .sum()
        .reset_index()
        .rename(columns={"invoice_date": "date", "eligible_amount": "repeat_customer_sales"})
    )
    repeat_customer_sales["date"] = pd.to_datetime(repeat_customer_sales["date"])
    return repeat_customer_sales


def get_repeat_customer_sales_full(engine_local, date_range):
    repeat_sales = get_repeat_customer_sales(engine_local)
    date_df = pd.DataFrame({"date": pd.to_datetime(date_range)})
    merged = date_df.merge(repeat_sales, on="date", how="left")
    merged["repeat_customer_sales"] = clean_numeric_series(merged["repeat_customer_sales"])
    merged["date"] = merged["date"].dt.strftime("%d/%m/%Y")
    return merged


# ---------------- Birthday Customer Count ----------------
def get_birthday_customer_count(engine_local, window=15):
    df_members = pd.read_sql("SELECT card_no, dob FROM memberdata", engine_local)
    df_txns = pd.read_sql("SELECT cardno, invoice_date FROM transactionsdata", engine_local)

    df_members["card_no"] = df_members["card_no"].astype(str).str.split(".").str[0].str.strip()
    df_txns["cardno"] = df_txns["cardno"].astype(str).str.split(".").str[0].str.strip()

    df = pd.merge(df_txns, df_members, left_on="cardno", right_on="card_no", how="inner")

    df["invoice_date"] = pd.to_datetime(df["invoice_date"], errors="coerce")
    df["dob"] = pd.to_datetime(df["dob"], errors="coerce")
    df = df.dropna(subset=["invoice_date", "dob"])

    def safe_birthday(row):
        try:
            return pd.Timestamp(
                year=row["invoice_date"].year,
                month=row["dob"].month,
                day=row["dob"].day,
            )
        except ValueError:
            return pd.Timestamp(
                year=row["invoice_date"].year,
                month=row["dob"].month,
                day=28,
            )

    df["birthday_this_year"] = df.apply(safe_birthday, axis=1)
    df["days_diff"] = (df["invoice_date"] - df["birthday_this_year"]).dt.days
    df = df[df["days_diff"].between(-window, window)]

    counts = (
        df.groupby("birthday_this_year")["cardno"]
        .nunique()
        .reset_index()
        .rename(columns={"birthday_this_year": "date", "cardno": "birthday_customers"})
    )
    return counts


def get_birthday_customer_count_full(engine_local, date_range):
    birthday_count = get_birthday_customer_count(engine_local)
    date_df = pd.DataFrame({"date": pd.to_datetime(date_range)})
    merged = date_df.merge(birthday_count, on="date", how="left")
    merged["birthday_customers"] = merged["birthday_customers"].fillna(0).astype(int)
    merged["date"] = merged["date"].dt.strftime("%d/%m/%Y")
    return merged


# ---------------- Anniversary Customer Count ----------------
def get_anniversary_customer_count(engine_local, window=15):
    df_members = pd.read_sql("SELECT card_no, anniversary FROM memberdata", engine_local)
    df_txns = pd.read_sql("SELECT cardno, invoice_date FROM transactionsdata", engine_local)

    df_members["card_no"] = df_members["card_no"].astype(str).str.split(".").str[0].str.strip()
    df_txns["cardno"] = df_txns["cardno"].astype(str).str.split(".").str[0].str.strip()

    df = pd.merge(df_txns, df_members, left_on="cardno", right_on="card_no", how="inner")

    df["invoice_date"] = pd.to_datetime(df["invoice_date"], errors="coerce")
    df["anniversary"] = pd.to_datetime(df["anniversary"], errors="coerce")
    df = df.dropna(subset=["invoice_date", "anniversary"])

    def safe_anniversary(row):
        try:
            return pd.Timestamp(
                year=row["invoice_date"].year,
                month=row["anniversary"].month,
                day=row["anniversary"].day,
            )
        except ValueError:
            return pd.Timestamp(
                year=row["invoice_date"].year,
                month=row["anniversary"].month,
                day=28,
            )

    df["anniversary_this_year"] = df.apply(safe_anniversary, axis=1)
    df["days_diff"] = (df["invoice_date"] - df["anniversary_this_year"]).dt.days
    df = df[df["days_diff"].between(-window, window)]

    counts = (
        df.groupby("anniversary_this_year")["cardno"]
        .nunique()
        .reset_index()
        .rename(columns={"anniversary_this_year": "date", "cardno": "anniversary_customers"})
    )
    return counts


def get_anniversary_customer_count_full(engine_local, date_range):
    annv_count = get_anniversary_customer_count(engine_local)
    date_df = pd.DataFrame({"date": pd.to_datetime(date_range)})
    merged = date_df.merge(annv_count, on="date", how="left")
    merged["anniversary_customers"] = merged["anniversary_customers"].fillna(0).astype(int)
    merged["date"] = merged["date"].dt.strftime("%d/%m/%Y")
    return merged


# ---------------- Birthday Customer Sales ----------------
def get_birthday_customer_sales(engine_local, window=15):
    df_members = pd.read_sql("SELECT card_no, dob FROM memberdata", engine_local)
    df_txns = pd.read_sql(
        "SELECT cardno, invoice_date, eligible_amount FROM transactionsdata",
        engine_local,
    )

    df_members["card_no"] = df_members["card_no"].astype(str).str.split(".").str[0].str.strip()
    df_txns["cardno"] = df_txns["cardno"].astype(str).str.split(".").str[0].str.strip()

    df = pd.merge(df_txns, df_members, left_on="cardno", right_on="card_no", how="inner")

    df["invoice_date"] = pd.to_datetime(df["invoice_date"], errors="coerce")
    df["dob"] = pd.to_datetime(df["dob"], errors="coerce")
    df["eligible_amount"] = clean_numeric_series(df["eligible_amount"])
    df = df.dropna(subset=["invoice_date", "dob"])

    def safe_birthday(row):
        try:
            return pd.Timestamp(
                year=row["invoice_date"].year,
                month=row["dob"].month,
                day=row["dob"].day,
            )
        except ValueError:
            return pd.Timestamp(
                year=row["invoice_date"].year,
                month=row["dob"].month,
                day=28,
            )

    df["birthday_this_year"] = df.apply(safe_birthday, axis=1)
    df["days_diff"] = (df["invoice_date"] - df["birthday_this_year"]).dt.days
    df = df[df["days_diff"].between(-window, window)]

    sales = (
        df.groupby("birthday_this_year")["eligible_amount"]
        .sum()
        .reset_index()
        .rename(
            columns={
                "birthday_this_year": "date",
                "eligible_amount": "BirthdayCustomerSales",
            }
        )
    )
    return sales


def get_birthday_customer_sales_full(engine_local, date_range):
    birthday_sales = get_birthday_customer_sales(engine_local)
    date_df = pd.DataFrame({"date": pd.to_datetime(date_range)})
    merged = date_df.merge(birthday_sales, on="date", how="left")
    merged["BirthdayCustomerSales"] = clean_numeric_series(merged["BirthdayCustomerSales"])
    merged["date"] = merged["date"].dt.strftime("%d/%m/%Y")
    return merged


# ---------------- Anniversary Customer Sales ----------------
def get_anniversary_customer_sales(engine_local, window=15):
    df_members = pd.read_sql("SELECT card_no, anniversary FROM memberdata", engine_local)
    df_txns = pd.read_sql(
        "SELECT cardno, invoice_date, eligible_amount FROM transactionsdata",
        engine_local,
    )

    df_members["card_no"] = df_members["card_no"].astype(str).str.split(".").str[0].str.strip()
    df_txns["cardno"] = df_txns["cardno"].astype(str).str.split(".").str[0].str.strip()

    df = pd.merge(df_txns, df_members, left_on="cardno", right_on="card_no", how="inner")

    df["invoice_date"] = pd.to_datetime(df["invoice_date"], errors="coerce")
    df["anniversary"] = pd.to_datetime(df["anniversary"], errors="coerce")
    df["eligible_amount"] = clean_numeric_series(df["eligible_amount"])
    df = df.dropna(subset=["invoice_date", "anniversary"])

    def safe_anniversary(row):
        try:
            return pd.Timestamp(
                year=row["invoice_date"].year,
                month=row["anniversary"].month,
                day=row["anniversary"].day,
            )
        except ValueError:
            return pd.Timestamp(
                year=row["invoice_date"].year,
                month=row["anniversary"].month,
                day=28,
            )

    df["anniversary_this_year"] = df.apply(safe_anniversary, axis=1)
    df["days_diff"] = (df["invoice_date"] - df["anniversary_this_year"]).dt.days
    df = df[df["days_diff"].between(-window, window)]

    sales = (
        df.groupby("anniversary_this_year")["eligible_amount"]
        .sum()
        .reset_index()
        .rename(
            columns={
                "anniversary_this_year": "date",
                "eligible_amount": "AnnvCustomerSales",
            }
        )
    )
    return sales


def get_anniversary_customer_sales_full(engine_local, date_range):
    annv_sales = get_anniversary_customer_sales(engine_local)
    date_df = pd.DataFrame({"date": pd.to_datetime(date_range)})
    merged = date_df.merge(annv_sales, on="date", how="left")
    merged["AnnvCustomerSales"] = clean_numeric_series(merged["AnnvCustomerSales"])
    merged["date"] = merged["date"].dt.strftime("%d/%m/%Y")
    return merged


# ---------------- Total Customer Transactions ----------------
def get_total_customer_transactions(engine_local, date_range):
    query = """
    SELECT
        invoice_date,
        cardno
    FROM transactionsdata
    """
    df_txns = pd.read_sql(query, engine_local)
    df_txns["invoice_date"] = pd.to_datetime(df_txns["invoice_date"], errors="coerce")
    df_txns = df_txns.dropna(subset=["invoice_date"])

    txn_count = (
        df_txns.groupby(df_txns["invoice_date"].dt.date)["cardno"]
        .nunique()
        .reset_index()
        .rename(columns={"cardno": "TotalCustomerTransactions", "invoice_date": "date"})
    )
    txn_count["date"] = pd.to_datetime(txn_count["date"], errors="coerce")
    return txn_count


def get_total_customer_transactions_full(engine_local, date_range):
    txn_count = get_total_customer_transactions(engine_local, date_range)
    date_df = pd.DataFrame({"date": pd.to_datetime(date_range)})
    merged = date_df.merge(txn_count, on="date", how="left")
    merged["TotalCustomerTransactions"] = merged["TotalCustomerTransactions"].fillna(0).astype(int)
    merged["date"] = merged["date"].dt.strftime("%d/%m/%Y")
    return merged


# ---------------- Transacted Customer Sales ----------------
def get_transacted_customer_sales(engine_local):
    query = """
    SELECT
        invoice_date,
        cardno,
        eligible_amount
    FROM transactionsdata
    """
    df_txns = pd.read_sql(query, engine_local)
    df_txns["invoice_date"] = pd.to_datetime(df_txns["invoice_date"], errors="coerce")
    df_txns["eligible_amount"] = clean_numeric_series(df_txns["eligible_amount"])
    df_txns = df_txns.dropna(subset=["invoice_date"])

    sales_df = (
        df_txns.groupby(df_txns["invoice_date"].dt.date)["eligible_amount"]
        .sum()
        .reset_index()
        .rename(
            columns={
                "eligible_amount": "TransactedCustomerSales",
                "invoice_date": "date",
            }
        )
    )
    sales_df["date"] = pd.to_datetime(sales_df["date"], errors="coerce")
    return sales_df


def get_transacted_customer_sales_full(engine_local, date_range):
    sales_df = get_transacted_customer_sales(engine_local)
    date_df = pd.DataFrame({"date": pd.to_datetime(date_range)})
    merged = date_df.merge(sales_df, on="date", how="left")
    merged["TransactedCustomerSales"] = clean_numeric_series(merged["TransactedCustomerSales"])
    merged["date"] = merged["date"].dt.strftime("%d/%m/%Y")
    return merged


# ---------------- Customer Birthdays Per Day ----------------
def get_customer_birthdays_perday(engine_local):
    member_df = pd.read_sql(
        """
        SELECT card_no, dob, enrollmentdate
        FROM memberdata
        WHERE enrollmentdate IS NOT NULL AND dob IS NOT NULL
        """,
        engine_local,
    )

    member_df["dob"] = pd.to_datetime(member_df["dob"], errors="coerce")
    member_df["enrollmentdate"] = pd.to_datetime(member_df["enrollmentdate"], errors="coerce")

    member_df["birth_month"] = member_df["dob"].dt.month
    member_df["birth_day"] = member_df["dob"].dt.day
    member_df["enroll_year_month"] = member_df["enrollmentdate"].dt.to_period("M")

    max_date = member_df["enrollmentdate"].max()
    date_range = pd.date_range(start="2021-04-01", end=max_date)

    results = []
    for current_date in date_range:
        cutoff_period = current_date.to_period("M")
        enrolled_cust = member_df[member_df["enroll_year_month"] <= cutoff_period]
        birthday_cust = enrolled_cust[
            (enrolled_cust["birth_month"] == current_date.month)
            & (enrolled_cust["birth_day"] == current_date.day)
        ]
        cust_count = birthday_cust["card_no"].nunique()
        results.append({"date": current_date, "CustomerBirthdaysPerday": cust_count})

    df_birthdays = pd.DataFrame(results)
    return df_birthdays


def get_customer_birthdays_perday_full(engine_local, date_range):
    birthday_df = get_customer_birthdays_perday(engine_local)
    date_df = pd.DataFrame({"date": pd.to_datetime(date_range)})
    merged = date_df.merge(birthday_df, on="date", how="left")
    merged["CustomerBirthdaysPerday"] = merged["CustomerBirthdaysPerday"].fillna(0).astype(int)
    merged["date"] = merged["date"].dt.strftime("%d/%m/%Y")
    return merged


# ---------------- Customer Anniversaries Per Day ----------------
def get_customer_anniversaries_perday(engine_local):
    member_df = pd.read_sql(
        """
        SELECT card_no, anniversary, enrollmentdate
        FROM memberdata
        WHERE enrollmentdate IS NOT NULL AND anniversary IS NOT NULL
        """,
        engine_local,
    )

    member_df["anniversary"] = pd.to_datetime(member_df["anniversary"], errors="coerce")
    member_df["enrollmentdate"] = pd.to_datetime(member_df["enrollmentdate"], errors="coerce")

    member_df["anniv_month"] = member_df["anniversary"].dt.month
    member_df["anniv_day"] = member_df["anniversary"].dt.day
    member_df["enroll_year_month"] = member_df["enrollmentdate"].dt.to_period("M")

    max_date = member_df["enrollmentdate"].max()
    date_range = pd.date_range(start="2021-04-01", end=max_date)

    results = []
    for current_date in date_range:
        cutoff_period = current_date.to_period("M")
        enrolled_cust = member_df[member_df["enroll_year_month"] <= cutoff_period]
        anniversary_cust = enrolled_cust[
            (enrolled_cust["anniv_month"] == current_date.month)
            & (enrolled_cust["anniv_day"] == current_date.day)
        ]
        cust_count = anniversary_cust["card_no"].nunique()
        results.append({"date": current_date, "CustomerAnniversariesPerday": cust_count})

    df_anniversaries = pd.DataFrame(results)
    return df_anniversaries


def get_customer_anniversaries_perday_full(engine_local, date_range):
    anniversary_df = get_customer_anniversaries_perday(engine_local)
    date_df = pd.DataFrame({"date": pd.to_datetime(date_range)})
    merged = date_df.merge(anniversary_df, on="date", how="left")
    merged["CustomerAnniversariesPerday"] = merged["CustomerAnniversariesPerday"].fillna(0).astype(int)
    merged["date"] = merged["date"].dt.strftime("%d/%m/%Y")
    return merged


# ---------------- Daily Enrolled Customers ----------------
def get_daily_enrolled_customers(engine_local):
    df = pd.read_sql(
        '''
        SELECT enrollmentdate, card_no
        FROM public."memberdata"
        WHERE enrollmentdate IS NOT NULL
        ''',
        engine_local,
    )

    df["enrollmentdate"] = pd.to_datetime(df["enrollmentdate"], errors="coerce")

    daily_counts = (
        df.groupby("enrollmentdate")["card_no"]
        .nunique()
        .reset_index()
        .rename(columns={"enrollmentdate": "date", "card_no": "EnrolledCustomerCount"})
    )
    return daily_counts


def get_daily_enrolled_customers_full(engine_local, date_range):
    enrolled_df = get_daily_enrolled_customers(engine_local)
    date_df = pd.DataFrame({"date": pd.to_datetime(date_range)})
    merged = date_df.merge(enrolled_df, on="date", how="left")
    merged["EnrolledCustomerCount"] = merged["EnrolledCustomerCount"].fillna(0).astype(int)
    merged["date"] = merged["date"].dt.strftime("%d/%m/%Y")
    return merged


# ---------------- Members Archived Per Day ----------------
def get_members_archived(engine_local):
    enrollments = pd.read_sql(
        '''
        SELECT card_no, enrollmentdate
        FROM public."memberdata"
        WHERE enrollmentdate <= '2025-06-04'
        ''',
        engine_local,
    )
    last_txn = pd.read_sql(
        '''
        SELECT cardno, MAX(invoice_date) AS last_transaction_date
        FROM public."transactionsdata"
        GROUP BY cardno
        ''',
        engine_local,
    )

    enrollments.rename(columns={"card_no": "cardno"}, inplace=True)
    df = enrollments.merge(last_txn, on="cardno", how="left")

    df["enrollmentdate"] = pd.to_datetime(df["enrollmentdate"])
    df["last_transaction_date"] = pd.to_datetime(df["last_transaction_date"])

    date_range = pd.date_range(
        start=df["enrollmentdate"].min(),
        end=pd.to_datetime("2025-06-04"),
    )

    results = []
    for current_date in date_range:
        enrolled_customers = df[df["enrollmentdate"] <= current_date].copy()
        threshold_date = current_date - pd.DateOffset(months=36)
        archived_customers = enrolled_customers[
            (enrolled_customers["last_transaction_date"].isna())
            | (enrolled_customers["last_transaction_date"] < threshold_date)
        ]

        results.append(
            {
                "date": current_date,
                "MembersArchived": archived_customers["cardno"].nunique(),
            }
        )

    archived_df = pd.DataFrame(results)
    return archived_df


def get_members_archived_full(engine_local, date_range):
    archived_df = get_members_archived(engine_local)
    date_df = pd.DataFrame({"date": pd.to_datetime(date_range)})
    merged = date_df.merge(archived_df, on="date", how="left")
    merged["MembersArchived"] = merged["MembersArchived"].fillna(0).astype(int)
    merged["date"] = merged["date"].dt.strftime("%d/%m/%Y")
    return merged


# ---------------- Cross Channel Buyers Per Day ----------------
def get_cross_channel_buyers(engine_local):
    sql = """
    WITH calendar AS (
        SELECT generate_series(
            DATE '2021-04-01',
            (SELECT MAX(invoice_date::date) FROM transactionsdata),
            INTERVAL '1 day'
        )::date AS txn_date
    ),
    ta_first_txn AS (
        SELECT
            cardno,
            MIN(invoice_date::date) AS first_ta_date
        FROM transactionsdata
        WHERE LOWER(channel) = 'tanishq'
        GROUP BY cardno
    ),
    prior_other_txn AS (
        SELECT DISTINCT t.cardno
        FROM transactionsdata t
        JOIN ta_first_txn ta ON t.cardno = ta.cardno
        WHERE LOWER(t.channel) <> 'tanishq'
          AND t.invoice_date::date < ta.first_ta_date
    ),
    enrolled_before_ta AS (
        SELECT DISTINCT m.card_no
        FROM memberdata m
        JOIN ta_first_txn ta ON m.card_no = ta.cardno
        WHERE m.enrollmentdate::date < ta.first_ta_date
    ),
    cross_channel_buyers AS (
        SELECT cardno, first_ta_date
        FROM ta_first_txn
        WHERE cardno IN (
            SELECT cardno FROM prior_other_txn
            UNION
            SELECT card_no FROM enrolled_before_ta
        )
    )
    SELECT
        c.txn_date,
        COUNT(cb.cardno) AS cross_channel_buyer_count
    FROM
        calendar c
    LEFT JOIN cross_channel_buyers cb
        ON cb.first_ta_date = c.txn_date
    GROUP BY
        c.txn_date
    ORDER BY
        c.txn_date;
    """
    df = pd.read_sql(sql, engine_local)
    df.rename(
        columns={"txn_date": "date", "cross_channel_buyer_count": "CrossChannelBuyers"},
        inplace=True,
    )
    df["date"] = pd.to_datetime(df["date"], errors="coerce")
    return df


def get_cross_channel_buyers_full(engine_local, date_range):
    df_ccb = get_cross_channel_buyers(engine_local)
    date_df = pd.DataFrame({"date": pd.to_datetime(date_range)})
    merged = date_df.merge(df_ccb, on="date", how="left")
    merged["CrossChannelBuyers"] = merged["CrossChannelBuyers"].fillna(0).astype(int)
    merged["date"] = merged["date"].dt.strftime("%d/%m/%Y")
    return merged


# ---------------- Diamond Enthusiasts ----------------
def get_diamond_enthusiasts(engine_local, dates):
    # dates is descending; use min & max correctly
    start_date = pd.to_datetime(dates[-1]).strftime("%Y-%m-%d")
    end_date = pd.to_datetime(dates[0]).strftime("%Y-%m-%d")
    sql = """
        SELECT 
            invoice_date::date AS txn_date,
            COUNT(DISTINCT cardno) AS diamond_enthusiast_count
        FROM transactionsdata
        WHERE category ILIKE %s
          AND invoice_date::date BETWEEN %s AND %s
        GROUP BY invoice_date::date
        ORDER BY invoice_date::date;
    """
    pattern = "%diamond%"
    params = (pattern, start_date, end_date)
    df = pd.read_sql(sql, engine_local, params=params)
    df.rename(
        columns={"txn_date": "date", "diamond_enthusiast_count": "DiamondEnthusiasts"},
        inplace=True,
    )
    df["date"] = pd.to_datetime(df["date"], errors="coerce")
    return df


def get_diamond_enthusiasts_full(engine_local, date_range):
    df_de = get_diamond_enthusiasts(engine_local, date_range)
    date_df = pd.DataFrame({"date": pd.to_datetime(date_range)})
    merged = date_df.merge(df_de, on="date", how="left")
    merged["DiamondEnthusiasts"] = merged["DiamondEnthusiasts"].fillna(0).astype(int)
    merged["date"] = merged["date"].dt.strftime("%d/%m/%Y")
    return merged


# ---------------- Dormant Customers Per Day ----------------
def get_dormant_customers(engine_local):
    sql = """
    WITH calendar AS (
        SELECT generate_series(
            DATE '2021-04-01',
            (SELECT MAX(invoice_date::date) FROM transactionsdata),
            INTERVAL '1 day'
        )::date AS cal_date
    ),
    last_txn AS (
        SELECT
            cardno,
            MAX(invoice_date::date) AS last_txn_date
        FROM transactionsdata
        WHERE CAST(eligible_amount AS NUMERIC) <> 0
        GROUP BY cardno
    ),
    eligible_members AS (
        SELECT
            m.card_no,
            m.pointbalance,
            l.last_txn_date
        FROM memberdata m
        LEFT JOIN last_txn l ON m.card_no = l.cardno
        WHERE CAST(m.pointbalance AS NUMERIC) > 50
    ),
    daily_dormant AS (
        SELECT
            cal.cal_date,
            COUNT(*) AS dormant_count
        FROM calendar cal
        JOIN eligible_members em ON
            em.last_txn_date IS NOT NULL
            AND em.last_txn_date < (cal.cal_date - INTERVAL '6 months')
        GROUP BY cal.cal_date
    )
    SELECT
        cal.cal_date,
        COALESCE(dd.dormant_count, 0) AS dormant_customer_count
    FROM calendar cal
    LEFT JOIN daily_dormant dd ON cal.cal_date = dd.cal_date
    ORDER BY cal.cal_date;
    """
    df = pd.read_sql(sql, engine_local)
    df.rename(
        columns={"cal_date": "date", "dormant_customer_count": "DormantCustomers"},
        inplace=True,
    )
    df["date"] = pd.to_datetime(df["date"], errors="coerce")
    return df


def get_dormant_customers_full(engine_local, date_range):
    df_dc = get_dormant_customers(engine_local)
    date_df = pd.DataFrame({"date": pd.to_datetime(date_range)})
    merged = date_df.merge(df_dc, on="date", how="left")
    merged["DormantCustomers"] = merged["DormantCustomers"].fillna(0).astype(int)
    merged["date"] = merged["date"].dt.strftime("%d/%m/%Y")
    return merged


# ---------------- Low Point Balance Customers ----------------
def get_low_point_balance_customers(engine_local):
    sql = """
    WITH calendar AS (
        SELECT generate_series(
            DATE '2021-04-01',
            (SELECT MAX(invoice_date::date) FROM transactionsdata),
            INTERVAL '1 day'
        )::date AS cal_date
    )
    SELECT
        cal.cal_date,
        COUNT(*) FILTER (
            WHERE CAST(m.pointbalance AS NUMERIC) < 50
              AND m.enrollmentdate::date <= cal.cal_date
        ) AS low_point_balance_customers
    FROM
        calendar cal
    CROSS JOIN
        memberdata m
    GROUP BY
        cal.cal_date
    ORDER BY
        cal.cal_date;
    """
    df = pd.read_sql(sql, engine_local)
    df.rename(
        columns={"cal_date": "date", "low_point_balance_customers": "LowPointBalanceCustomers"},
        inplace=True,
    )
    df["date"] = pd.to_datetime(df["date"], errors="coerce")
    return df


def get_low_point_balance_customers_full(engine_local, date_range):
    df_lp = get_low_point_balance_customers(engine_local)
    date_df = pd.DataFrame({"date": pd.to_datetime(date_range)})
    merged = date_df.merge(df_lp, on="date", how="left")
    merged["LowPointBalanceCustomers"] = merged["LowPointBalanceCustomers"].fillna(0).astype(int)
    merged["date"] = merged["date"].dt.strftime("%d/%m/%Y")
    return merged


# ---------------- Active Customers ----------------
def get_active_customers(engine_local):
    sql = """
    WITH calendar AS (
        SELECT generate_series(
            DATE '2021-04-01',
            (SELECT MAX(invoice_date::date) FROM transactionsdata),
            INTERVAL '1 day'
        )::date AS cal_date
    ),
    active_customers AS (
        SELECT DISTINCT m.card_no, t.invoice_date::date AS txn_date
        FROM memberdata m
        JOIN transactionsdata t
            ON m.card_no = t.cardno
        WHERE
            CAST(t.eligible_amount AS NUMERIC) <> 0
            AND t.invoice_date::date >= m.enrollmentdate::date
    )
    SELECT
        c.cal_date,
        COUNT(DISTINCT a.card_no) FILTER (
            WHERE a.txn_date = c.cal_date
        ) AS active_customer_count
    FROM calendar c
    LEFT JOIN active_customers a
        ON a.txn_date = c.cal_date
    GROUP BY c.cal_date
    ORDER BY c.cal_date;
    """
    df = pd.read_sql(sql, engine_local)
    df.rename(
        columns={"cal_date": "date", "active_customer_count": "ActiveCustomers"},
        inplace=True,
    )
    df["date"] = pd.to_datetime(df["date"], errors="coerce")
    return df


def get_active_customers_full(engine_local, date_range):
    df_active = get_active_customers(engine_local)
    date_df = pd.DataFrame({"date": pd.to_datetime(date_range)})
    merged = date_df.merge(df_active, on="date", how="left")
    merged["ActiveCustomers"] = merged["ActiveCustomers"].fillna(0).astype(int)
    merged["date"] = merged["date"].dt.strftime("%d/%m/%Y")
    return merged


# ---------------- Campaigns Deployed ----------------
def get_campaigns_deployed(engine_local):
    sql = """
    WITH normalized AS (
    SELECT
        id,
        CASE
            WHEN "Deployment_date" ~ '^\\d{4}-\\d{2}-\\d{2}'
                THEN "Deployment_date"::date
            WHEN "Deployment_date" ~ '^\\d{2}-\\d{2}-\\d{4}'
                THEN to_date("Deployment_date", 'DD-MM-YYYY')
            ELSE NULL
        END AS deploy_date
    FROM campaigndata
    ),
    calendar AS (
        SELECT generate_series(
            DATE '2021-04-01',
            (SELECT MAX(deploy_date) FROM normalized),
            INTERVAL '1 day'
        )::date AS cal_date
    )
    SELECT
        c.cal_date,
        COUNT(n.id) FILTER (WHERE n.deploy_date = c.cal_date) AS campaigns_deployed
    FROM calendar c
    LEFT JOIN normalized n
        ON n.deploy_date = c.cal_date
    GROUP BY c.cal_date
    ORDER BY c.cal_date;
    """
    df = pd.read_sql(sql, engine_local)
    df.rename(
        columns={"cal_date": "date", "campaigns_deployed": "CampaignsDeployed"},
        inplace=True,
    )
    df["date"] = pd.to_datetime(df["date"], format="%Y-%m-%d")
    return df


def get_campaigns_deployed_full(engine_local, date_range):
    df_campaigns = get_campaigns_deployed(engine_local)
    date_df = pd.DataFrame({"date": pd.to_datetime(date_range)})
    merged = date_df.merge(df_campaigns, on="date", how="left")
    merged["CampaignsDeployed"] = merged["CampaignsDeployed"].fillna(0).astype(int)
    merged["date"] = merged["date"].dt.strftime("%d/%m/%Y")
    return merged


# ---------------- Targeted Count ----------------
def get_targeted_count(engine_local):
    sql = """
    WITH calendar AS (
      SELECT generate_series(
          DATE '2021-04-01',
          (SELECT MAX(
                  CASE
                      WHEN "Deployment_date" SIMILAR TO '__-__-____%' THEN to_date("Deployment_date", 'DD-MM-YYYY')
                      WHEN "Deployment_date" SIMILAR TO '____-__-____%' THEN to_date(SUBSTRING("Deployment_date" FOR 10), 'YYYY-MM-DD')
                      ELSE NULL
                  END
              ) FROM campaigndata),
          INTERVAL '1 day'
      )::date AS cal_date
      )
      SELECT
          c.cal_date,
          COALESCE(SUM(
              CASE
                  WHEN TRIM(cd."Target_Count") ~ '^[0-9]+$' THEN TRIM(cd."Target_Count")::integer
                  ELSE 0
              END
          ) FILTER (
                  WHERE
                      CASE
                          WHEN cd."Deployment_date" SIMILAR TO '__-__-____%' THEN to_date(cd."Deployment_date", 'DD-MM-YYYY')
                          WHEN cd."Deployment_date" SIMILAR TO '____-__-____%' THEN to_date(SUBSTRING(cd."Deployment_date" FOR 10), 'YYYY-MM-DD')
                          ELSE NULL
                      END = c.cal_date
              ), 0) AS targetedcount
      FROM calendar c
      LEFT JOIN campaigndata cd
          ON
               CASE
                   WHEN cd."Deployment_date" SIMILAR TO '__-__-____%' THEN to_date(cd."Deployment_date", 'DD-MM-YYYY')
                   WHEN cd."Deployment_date" SIMILAR TO '____-__-____%' THEN to_date(SUBSTRING(cd."Deployment_date" FOR 10), 'YYYY-MM-DD')
                   ELSE NULL
               END = c.cal_date
      GROUP BY c.cal_date
      ORDER BY c.cal_date;
    """
    df = pd.read_sql(text(sql), engine_local)
    df.rename(columns={"cal_date": "date"}, inplace=True)
    df["date"] = pd.to_datetime(df["date"], errors="coerce")
    return df


def get_targeted_count_full(engine_local, date_range):
    df_targeted = get_targeted_count(engine_local)
    date_df = pd.DataFrame({"date": pd.to_datetime(date_range)})
    merged = date_df.merge(df_targeted, on="date", how="left")
    merged["targetedcount"] = merged["targetedcount"].fillna(0).astype(int)
    merged["date"] = merged["date"].dt.strftime("%d/%m/%Y")
    return merged


# ---------------- Buyers ----------------
def get_buyers(engine_local):
    sql = """
    WITH calendar AS (
      SELECT generate_series(
          DATE '2021-04-01',
          (SELECT MAX(
                  CASE
                      WHEN "Deployment_date" SIMILAR TO '__-__-____%' THEN to_date("Deployment_date", 'DD-MM-YYYY')
                      WHEN "Deployment_date" SIMILAR TO '____-__-____%' THEN to_date(SUBSTRING("Deployment_date" FOR 10), 'YYYY-MM-DD')
                      ELSE NULL
                  END
              ) FROM campaigndata),
          INTERVAL '1 day'
      )::date AS cal_date
      )
      SELECT
          c.cal_date,
          COALESCE(SUM(
              CASE
                  WHEN TRIM(cd."Buyers") ~ '^[0-9]+$' THEN TRIM(cd."Buyers")::integer
                  ELSE 0
              END
          ) FILTER (
                  WHERE
                      CASE
                          WHEN cd."Deployment_date" SIMILAR TO '__-__-____%' THEN to_date(cd."Deployment_date", 'DD-MM-YYYY')
                          WHEN cd."Deployment_date" SIMILAR TO '____-__-____%' THEN to_date(SUBSTRING(cd."Deployment_date" FOR 10), 'YYYY-MM-DD')
                          ELSE NULL
                      END = c.cal_date
              ), 0) AS buyers
      FROM calendar c
      LEFT JOIN campaigndata cd
          ON
               CASE
                   WHEN cd."Deployment_date" SIMILAR TO '__-__-____%' THEN to_date(cd."Deployment_date", 'DD-MM-YYYY')
                   WHEN cd."Deployment_date" SIMILAR TO '____-__-____%' THEN to_date(SUBSTRING(cd."Deployment_date" FOR 10), 'YYYY-MM-DD')
                   ELSE NULL
               END = c.cal_date
      GROUP BY c.cal_date
      ORDER BY c.cal_date;
    """
    df = pd.read_sql(text(sql), engine_local)
    df.rename(columns={"cal_date": "date", "buyers": "Buyers"}, inplace=True)
    df["date"] = pd.to_datetime(df["date"], errors="coerce")
    return df


def get_buyers_full(engine_local, date_range):
    df_buyers = get_buyers(engine_local)
    date_df = pd.DataFrame({"date": pd.to_datetime(date_range)})
    merged = date_df.merge(df_buyers, on="date", how="left")
    merged["Buyers"] = merged["Buyers"].fillna(0).astype(int)
    merged["date"] = merged["date"].dt.strftime("%d/%m/%Y")
    return merged


# ---------------- Incremental Revenue ----------------
def get_incremental_rev(engine_local):
    sql = """
    WITH calendar AS (
      SELECT generate_series(
          DATE '2021-04-01',
          (SELECT MAX(
                  CASE
                      WHEN "Deployment_date" SIMILAR TO '__-__-____%' THEN to_date("Deployment_date", 'DD-MM-YYYY')
                      WHEN "Deployment_date" SIMILAR TO '____-__-____%' THEN to_date(SUBSTRING("Deployment_date" FOR 10), 'YYYY-MM-DD')
                      ELSE NULL
                  END
              ) FROM campaigndata),
          INTERVAL '1 day'
      )::date AS cal_date
      )
      SELECT
          c.cal_date,
          COALESCE(SUM(
              CASE
                  WHEN TRIM(cd."Incremental_rev") ~ '^-?[0-9]+(\\.[0-9]+)?$' THEN TRIM(cd."Incremental_rev")::numeric
                  ELSE 0
              END
          ) FILTER (
                  WHERE
                      CASE
                          WHEN cd."Deployment_date" SIMILAR TO '__-__-____%' THEN to_date(cd."Deployment_date", 'DD-MM-YYYY')
                          WHEN cd."Deployment_date" SIMILAR TO '____-__-____%' THEN to_date(SUBSTRING(cd."Deployment_date" FOR 10), 'YYYY-MM-DD')
                          ELSE NULL
                      END = c.cal_date
              ), 0) AS increment_rev
      FROM calendar c
      LEFT JOIN campaigndata cd
          ON
               CASE
                   WHEN cd."Deployment_date" SIMILAR TO '__-__-____%' THEN to_date(cd."Deployment_date", 'DD-MM-YYYY')
                   WHEN cd."Deployment_date" SIMILAR TO '____-__-____%' THEN to_date(SUBSTRING(cd."Deployment_date" FOR 10), 'YYYY-MM-DD')
                   ELSE NULL
               END = c.cal_date
      GROUP BY c.cal_date
      ORDER BY c.cal_date;
    """
    df = pd.read_sql(text(sql), engine_local)
    df.rename(columns={"cal_date": "date", "increment_rev": "IncrementalRev"}, inplace=True)
    df["date"] = pd.to_datetime(df["date"], errors="coerce")
    df["IncrementalRev"] = clean_numeric_series(df["IncrementalRev"])
    return df


def get_incremental_rev_full(engine_local, date_range):
    df_rev = get_incremental_rev(engine_local)
    date_df = pd.DataFrame({"date": pd.to_datetime(date_range)})
    merged = date_df.merge(df_rev, on="date", how="left")
    merged["IncrementalRev"] = clean_numeric_series(merged["IncrementalRev"])
    merged["date"] = merged["date"].dt.strftime("%d/%m/%Y")
    return merged


# ---------------- Campaign Details ----------------
def get_campaign_details(engine_local):
    sql = """
    WITH formatted_data AS (
        SELECT
            CASE
                WHEN "Deployment_date" SIMILAR TO '__-__-____%' THEN to_date("Deployment_date", 'DD-MM-YYYY')
                WHEN "Deployment_date" SIMILAR TO '____-__-____%' THEN to_date(SUBSTRING("Deployment_date" FOR 10), 'YYYY-MM-DD')
                ELSE NULL
            END AS deploy_date,
            "Campaign_Name",
            "Channel",
            "Brand",
            "Region",
            CASE 
                WHEN TRIM("Sale_Value1") ~ '^-?[0-9]+(\\.[0-9]+)?$' THEN "Sale_Value1"::numeric
                ELSE 0
            END AS sale_value1,
            CASE 
                WHEN TRIM("Conversion1") ~ '^-?[0-9]+(\\.[0-9]+)?$' THEN "Conversion1"::numeric
                ELSE 0
            END AS conversion1
        FROM campaigndata
        WHERE "Deployment_date" IS NOT NULL
          AND "Region" = 'UAE'
    )
    SELECT 
        deploy_date AS date,
        STRING_AGG(DISTINCT "Campaign_Name", ', ') AS Campaign,
        STRING_AGG(DISTINCT "Channel", ', ') AS Channel,
        STRING_AGG(DISTINCT "Brand", ', ') AS Brand,
        STRING_AGG(DISTINCT "Region", ', ') AS Region,
        SUM(sale_value1) AS SaleValue1,
        AVG(conversion1) AS Conversion1
    FROM formatted_data
    GROUP BY deploy_date
    ORDER BY deploy_date;
    """
    df = pd.read_sql(text(sql), engine_local)
    df["date"] = pd.to_datetime(df["date"], errors="coerce")
    if "SaleValue1" in df.columns:
        df["SaleValue1"] = clean_numeric_series(df["SaleValue1"])
    if "Conversion1" in df.columns:
        df["Conversion1"] = clean_numeric_series(df["Conversion1"])
    return df


def get_campaign_details_full(engine_local, date_range):
    df_details = get_campaign_details(engine_local)
    date_df = pd.DataFrame({"date": pd.to_datetime(date_range)})
    merged = date_df.merge(df_details, on="date", how="left")

    # Normalize names to lower
    merged.columns = [col.strip().lower() for col in merged.columns]

    defaults = {
        "campaign": "N/A",
        "channel": "N/A",
        "brand": "N/A",
        "region": "UAE",
        "salevalue1": 0.0,
        "conversion1": 0.0,
    }

    for col, default in defaults.items():
        if col not in merged.columns:
            merged[col] = default
        else:
            if col in ("salevalue1", "conversion1"):
                merged[col] = clean_numeric_series(merged[col])
            else:
                merged[col] = merged[col].fillna(default)

    merged["date"] = pd.to_datetime(merged["date"], errors="coerce").dt.strftime("%d/%m/%Y")

    merged.rename(
        columns={
            "campaign": "Campaign",
            "channel": "Channel",
            "brand": "Brand",
            "region": "Region",
            "salevalue1": "SaleValue1",
            "conversion1": "Conversion1",
        },
        inplace=True,
    )
    return merged


# ---------------- Previous Month Base ----------------
def get_previous_month_base_full(engine_local, date_range):
    date_df = pd.DataFrame({"date": pd.to_datetime(date_range)})
    date_df["PreviousMonthBase"] = 0
    target_date = pd.to_datetime("2025-06-01")
    date_df.loc[date_df["date"] == target_date, "PreviousMonthBase"] = 32980
    date_df["PreviousMonthBase"] = clean_numeric_series(date_df["PreviousMonthBase"])
    date_df["date"] = date_df["date"].dt.strftime("%d/%m/%Y")
    return date_df


# -------------------------------------------------------------------
# SAVE TO CONSOLIDATED TABLE
# -------------------------------------------------------------------
def save_to_consolidated_table(df, engine_local):
    """
    Save consolidated DataFrame into public.consolidateddata
    with schema validation + column rename mapping.
    """
    inspector = inspect(engine_local)
    db_columns = [
        col["name"]
        for col in inspector.get_columns("consolidateddata", schema="public")
    ]
    required_columns = set(db_columns) - {"id"}

    # Normalize column names: lower + replace spaces with underscore
    df.columns = [col.lower().replace(" ", "_") for col in df.columns]

    rename_mapping = {
        "newcustomercount": "newcustomercount",
        "repeat_customers": "repeatcustomercount",
        "new_customer_sales": "newcustomersales",
        "repeat_customer_sales": "repeatcustomersales",
        "birthdaycustomersales": "birthdaycustomersales",
        "annvcustomersales": "annvcustomersales",
        "transactedcustomersales": "transactedcustomersales",
        "birthday_customers": "birthdaycustomercount",
        "anniversary_customers": "anncustomercount",
        "totalcustomertransactions": "totalcustomertransactions",
        "customerbirthdaysperday": "customerbirthdaysperday",
        "customeranniversariesperday": "customeranniversariesperday",
        "enrolledcustomercount": "enrolledcustomercount",
        "membersarchived": "membersarchived",
        "crosschannelbuyers": "crosschannelbuyers",
        "diamondenthusiasts": "diamondenthusiasts",
        "dormantcustomers": "dormantcustomers",
        "lowpointbalancecustomers": "lowpointbalancecustomers",
        "activecustomers": "activecustomers",
        "campaignsdeployed": "campaignsdeployed",
        "targetedcount": "campaigntargetedcount",
        "buyers": "campaignbuyers",
        "incrementalrev": "campaignincrementalrev",
        "channel": "campaignchannel",
        "brand": "campaignbrand",
        "region": "campaignregion",
        "salevalue1": "campaignsalevalue1",
        "conversion1": "campaignconversion1",
        "previousmonthbase": "previousmonthbase",
        "campaign": "campaignname",
    }

    df = df.rename(columns=rename_mapping)

    # Format date for DB (YYYY-MM-DD)
    if "date" in df.columns:
        df["date"] = pd.to_datetime(
            df["date"], format="%d/%m/%Y", errors="coerce"
        ).dt.strftime("%Y-%m-%d")

    missing_cols = required_columns - set(df.columns)
    extra_cols = set(df.columns) - required_columns

    if missing_cols:
        raise ValueError(f"Missing columns in DataFrame: {missing_cols}")

    if extra_cols:
        print(f"Warning: Extra columns in DataFrame will be ignored: {extra_cols}")
        df = df[list(required_columns)]

    print("\n✅ Final columns in DataFrame before saving:")
    print(df.columns.tolist())

    df.to_sql(
        "consolidateddata",
        engine_local,
        schema="public",
        if_exists="append",
        index=False,
        method="multi",
    )


# -------------------------------------------------------------------
# SMALL HELPER
# -------------------------------------------------------------------
def ensure_datetime(df, col="Date", fmt="%d/%m/%Y"):
    if col in df.columns:
        df[col] = pd.to_datetime(df[col], format=fmt, errors="coerce")
    return df


# -------------------------------------------------------------------
# MASTER ORCHESTRATOR (AIRFLOW ENTRYPOINT)
# -------------------------------------------------------------------
def consolidated_data_prepare():
    """
    Main function called from Airflow DAG.

    1. Ensure consolidateddata table exists
    2. Build descending date range
    3. Compute all metrics
    4. Merge into one DataFrame
    5. Save into RDS consolidateddata
    6. Export Excel (matching colleague behaviour)
    """
    print("🚀 Starting consolidated data preparation…")

    engine_local = get_db_engine()

    # Ensure table exists
    create_consolidated_table()

    # Dates (descending)
    dates = get_date_range()
    df_dates = pd.DataFrame({"Date": pd.to_datetime(dates)})

    metrics_funcs = [
        get_new_customer_count_full,
        get_repeat_customer_count_full,
        get_new_customer_sales_full,
        get_repeat_customer_sales_full,
        get_birthday_customer_count_full,
        get_birthday_customer_sales_full,
        get_anniversary_customer_count_full,
        get_anniversary_customer_sales_full,
        get_total_customer_transactions_full,
        get_transacted_customer_sales_full,
        get_customer_birthdays_perday_full,
        get_customer_anniversaries_perday_full,
        get_daily_enrolled_customers_full,
        get_members_archived_full,
        get_cross_channel_buyers_full,
        get_diamond_enthusiasts_full,
        get_dormant_customers_full,
        get_low_point_balance_customers_full,
        get_active_customers_full,
        get_campaigns_deployed_full,
        get_targeted_count_full,
        get_buyers_full,
        get_incremental_rev_full,
        get_campaign_details_full,
        get_previous_month_base_full,
    ]

    metric_dfs = []
    for func in metrics_funcs:
        df_m = func(engine_local, dates)
        df_m.rename(columns={"date": "Date"}, inplace=True)
        df_m = ensure_datetime(df_m, "Date", "%d/%m/%Y")
        metric_dfs.append(df_m)

    df = df_dates.copy()
    for mdf in metric_dfs:
        df = df.merge(mdf, on="Date", how="left")

    # Make sure Date is string dd/mm/YYYY for Excel
    df["Date"] = pd.to_datetime(df["Date"]).dt.strftime("%d/%m/%Y")
    df_dates["Date"] = pd.to_datetime(df_dates["Date"]).dt.strftime("%d/%m/%Y")

    # Save to DB (service handles normalisation)
    df_for_db = df.copy()
    df_for_db.rename(columns={"Date": "date"}, inplace=True)
    save_to_consolidated_table(df_for_db, engine_local)

    # Type casting for Excel visual (doesn't affect DB)
    int_cols = [
        "NewCustomerCount",
        "RepeatCustomerCount",
        "birthday_customers",
        "anniversary_customers",
        "TotalCustomerTransactions",
        "CustomerBirthdaysPerday",
        "CustomerAnniversariesPerday",
        "EnrolledCustomerCount",
        "MembersArchived",
        "CrossChannelBuyers",
        "DiamondEnthusiasts",
        "DormantCustomers",
        "LowPointBalanceCustomers",
        "ActiveCustomers",
        "CampaignsDeployed",
        "targetedcount",
        "Buyers",
        "IncrementalRev",
        "PreviousMonthBase",
    ]
    float_cols = [
        "NewCustomerSales",
        "RepeatCustomerSales",
        "BirthdayCustomerSales",
        "AnnvCustomerSales",
        "TransactedCustomerSales",
    ]

    for col in int_cols:
        if col in df.columns:
            df[col] = clean_numeric_series(df[col]).astype(int)

    for col in float_cols:
        if col in df.columns:
            df[col] = clean_numeric_series(df[col])

    # Excel export (as per colleague)
    output_folder = "output_excel"
    os.makedirs(output_folder, exist_ok=True)

    for f in glob.glob(os.path.join(output_folder, "*.xlsx")):
        os.remove(f)

    timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    output_file = os.path.join(output_folder, f"consolidated_data_{timestamp}.xlsx")

    with pd.ExcelWriter(output_file, engine="openpyxl") as writer:
        df.to_excel(writer, index=False, sheet_name="ConsolidatedData")
        df_dates.to_excel(writer, index=False, sheet_name="DateRange")

    print("✅ Consolidated data preparation complete.")
    return output_file, f"consolidated_data_{timestamp}.xlsx"
"""
this excel file is saved in the docker container.to view this locally, copy the file from the docker container to the local machine using the following command:
docker cp airflow-docker-airflow-worker-1:/opt/airflow/output_excel/consolidated_data_20251127_075948.xlsx /home/mariyatta-tech/airflow-docker/
"""
