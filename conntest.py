import os
os.environ["DB_USER"] = "postgres"
os.environ["DB_PASS"] = "IuxVCPTPDNT4fwZPVPgP"
os.environ["DB_HOST"] = "titan-database-1.chkeu0qa25jq.us-east-1.rds.amazonaws.com"
os.environ["DB_PORT"] = "5432"
os.environ["DB_NAME"] = "airflowtest"
import pandas as pd
from sqlalchemy import create_engine
 
def get_db_connection():
    """Return a SQLAlchemy connection object using env vars."""
    user = os.environ["DB_USER"]
    pwd  = os.environ["DB_PASS"]
    host = os.environ["DB_HOST"]
    port = os.environ.get("DB_PORT", "5432")
    db   = os.environ["DB_NAME"]
    engine = create_engine(f"postgresql://{user}:{pwd}@{host}:{port}/{db}")
    return engine.connect()
 
def _read_query_df(query: str, parse_dates: list = None):
    """Execute SQL query and return DataFrame."""
    conn = get_db_connection()
    try:
        df = pd.read_sql(query, conn, parse_dates=parse_dates)
        print(df)
    finally:
        conn.close()
    return df
 
'''def _read_query_into_monthly_df(query: str, date_alias: str = "month"):
    """Execute SQL query and return a month-indexed DataFrame."""
    df = _read_query_df(query, parse_dates=[date_alias])
    df[date_alias] = pd.to_datetime(df[date_alias]).dt.to_period("M").dt.to_timestamp()
    return df
'''
query = "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'ORDER BY table_name;"
_read_query_df(query) 