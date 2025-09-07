# Author: Rayleen Padayachee
# Assessment: EFT Pipeline (Airflow + MySQL + Power BI)
# Date: 2025-09-07

from __future__ import annotations
import logging
from pathlib import Path
from datetime import timedelta

import pandas as pd
import pendulum
from airflow import DAG
from airflow.hooks.base import BaseHook
from airflow.operators.python import PythonOperator
from sqlalchemy import create_engine, text

DATA_ROOT = Path("/usr/local/airflow/include/data")
DIM_DIR = DATA_ROOT / "dim"
FACT_DIR = DATA_ROOT / "fact"

CONN_ID = "mysql_local"

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
}

def get_engine():
    c = BaseHook.get_connection(CONN_ID)
    url = f"mysql+mysqlconnector://{c.login}:{c.password}@{c.host}:{c.port}/{c.schema}"
    return create_engine(url, pool_pre_ping=True)

def _trim_strings(df: pd.DataFrame) -> pd.DataFrame:
    for col in df.columns:
        if pd.api.types.is_object_dtype(df[col]) or pd.api.types.is_string_dtype(df[col]):
            df[col] = df[col].astype("string").str.strip()
    return df

def load_dims():
    engine = get_engine()
    files = {
        "dim_banks": DIM_DIR / "DimBanks.csv",
        "dim_customers": DIM_DIR / "DimCustomers.csv",
        "dim_products": DIM_DIR / "DimProducts.csv",
        "dim_branches": DIM_DIR / "DimBranches.csv",
        "dim_accounts": DIM_DIR / "DimAccounts.csv",
        "dim_date": DIM_DIR / "DimDate.csv",
    }
    with engine.begin() as conn:
        for table, path in files.items():
            if not path.exists():
                logging.warning("Missing dimension file: %s", path)
                continue
            df = pd.read_csv(path)
            df = _trim_strings(df)
            if table == "dim_banks":
                df["BankID"] = pd.to_numeric(df["BankID"], errors="coerce").astype("Int64")
            elif table == "dim_customers":
                df["CustomerID"] = pd.to_numeric(df["CustomerID"], errors="coerce").astype("Int64")
                if "JoinDate" in df.columns:
                    df["JoinDate"] = pd.to_datetime(df["JoinDate"], errors="coerce").dt.date
            elif table == "dim_products":
                df["ProductID"] = pd.to_numeric(df["ProductID"], errors="coerce").astype("Int64")
                if "InterestRate" in df.columns:
                    df["InterestRate"] = pd.to_numeric(df["InterestRate"], errors="coerce")
            elif table == "dim_branches":
                df["BranchID"] = pd.to_numeric(df["BranchID"], errors="coerce").astype("Int64")
            elif table == "dim_accounts":
                for c in ["AccountID", "CustomerID"]:
                    df[c] = pd.to_numeric(df[c], errors="coerce").astype("Int64")
                if "OpenDate" in df.columns:
                    df["OpenDate"] = pd.to_datetime(df["OpenDate"], errors="coerce").dt.date
            elif table == "dim_date":
                if "Date" in df.columns:
                    df["Date"] = pd.to_datetime(df["Date"], errors="coerce").dt.date
                for c in ["DateID", "Day", "Month", "Quarter", "Year"]:
                    if c in df.columns:
                        df[c] = pd.to_numeric(df[c], errors="coerce").astype("Int64")
            key_cols = {
                "dim_banks": ["BankID"],
                "dim_customers": ["CustomerID"],
                "dim_products": ["ProductID"],
                "dim_branches": ["BranchID"],
                "dim_accounts": ["AccountID"],
                "dim_date": ["DateID"],
            }[table]
            before = len(df)
            df = df.dropna(subset=[c for c in key_cols if c in df.columns])
            if before != len(df):
                logging.info("Removed %d row(s) with null keys from %s", before - len(df), table)
            df = df.where(pd.notnull(df), None)
            conn.execute(text(f"TRUNCATE TABLE {table}"))
            df.to_sql(table, conn, if_exists="append", index=False, method="multi", chunksize=1000)

def load_facts():
    engine = get_engine()
    expected = [
        "TransactionID", "AccountID", "BranchID", "ProductID",
        "DateID", "Amount", "TransactionType", "Channel",
        "BalanceAfter", "BankID",
    ]
    fact_files = sorted(FACT_DIR.glob("FactTransactions_*.csv"))
    if not fact_files:
        logging.warning("No fact files found in %s", FACT_DIR)
    with engine.begin() as conn:
        for path in fact_files:
            df = pd.read_csv(path)
            df = _trim_strings(df)
            missing = [c for c in expected if c not in df.columns]
            if missing:
                logging.error("Skipping %s; missing columns: %s", path.name, missing)
                continue
            df = df[expected].copy()
            int_cols = ["TransactionID", "AccountID", "BranchID", "ProductID", "DateID", "BankID"]
            for c in int_cols:
                df[c] = pd.to_numeric(df[c], errors="coerce").astype("Int64")
            for c in ["Amount", "BalanceAfter"]:
                df[c] = pd.to_numeric(df[c], errors="coerce")
            before = len(df)
            df = df.dropna(subset=["TransactionID", "DateID", "Amount", "BankID"])
            if before != len(df):
                logging.info("Removed %d invalid row(s) from %s", before - len(df), path.name)
            df = df.where(pd.notnull(df), None)
            upsert_sql = text("""
                INSERT INTO fact_transactions
                (TransactionID, AccountID, BranchID, ProductID, DateID, Amount,
                 TransactionType, Channel, BalanceAfter, BankID)
                VALUES
                (:TransactionID, :AccountID, :BranchID, :ProductID, :DateID, :Amount,
                 :TransactionType, :Channel, :BalanceAfter, :BankID)
                ON DUPLICATE KEY UPDATE
                  AccountID=VALUES(AccountID),
                  BranchID=VALUES(BranchID),
                  ProductID=VALUES(ProductID),
                  DateID=VALUES(DateID),
                  Amount=VALUES(Amount),
                  TransactionType=VALUES(TransactionType),
                  Channel=VALUES(Channel),
                  BalanceAfter=VALUES(BalanceAfter),
                  BankID=VALUES(BankID),
                  load_ts=CURRENT_TIMESTAMP
            """))
            recs = df.to_dict(orient="records")
            CHUNK = 2000
            for i in range(0, len(recs), CHUNK):
                conn.execute(upsert_sql, recs[i:i+CHUNK])

def dq_checks():
    engine = get_engine()
    with engine.connect() as conn:
        c1 = conn.execute(text("SELECT COUNT(*) FROM fact_transactions")).scalar()
        if not c1 or c1 < 1:
            raise Exception("fact_transactions is empty")
        c2 = conn.execute(text("""
            SELECT COUNT(*) FROM fact_transactions
            WHERE Amount IS NULL OR BankID IS NULL OR DateID IS NULL
        """))
        c2 = c2.scalar()
        if c2 and c2 > 0:
            raise Exception(f"invalid rows in fact_transactions: {c2}")
        c3 = conn.execute(text("""
            SELECT COUNT(*) FROM fact_transactions
            WHERE CHAR_LENGTH(CAST(DateID AS CHAR)) <> 8
        """))
        c3 = c3.scalar()
        if c3 and c3 > 0:
            raise Exception(f"bad DateID length rows: {c3}")

def aggregate_daily():
    engine = get_engine()
    with engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO daily_bank_totals (DateID, BankID, total_amount, txn_count)
            SELECT DateID, BankID, SUM(Amount), COUNT(*)
            FROM fact_transactions
            GROUP BY DateID, BankID
            ON DUPLICATE KEY UPDATE
              total_amount = VALUES(total_amount),
              txn_count    = VALUES(txn_count),
              load_ts      = CURRENT_TIMESTAMP
        """))

OUTPUT_DIR = Path("/usr/local/airflow/include/output")

def export_reports():
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    engine = get_engine()

    with engine.connect() as conn:
        df1 = pd.read_sql(text("SELECT * FROM vw_top5_banks_last_7d"), conn)
    df1.to_csv(OUTPUT_DIR / "top5_banks_last_7d.csv", index=False)

    today = pendulum.now("Africa/Johannesburg")
    year, month = today.year, today.month

    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
        res = conn.exec_driver_sql(f"CALL sp_avg_txn_value_per_customer({year}, {month}, 0)")
        rows = res.fetchall()
        cols = res.keys()
        res.close()

    import pandas as pd
    df2 = pd.DataFrame(rows, columns=list(cols))
    df2.to_csv(OUTPUT_DIR / f"avg_txn_per_customer_{year}{month:02d}.csv", index=False)

with DAG(
    dag_id="etl_daily_bank_totals",
    start_date=pendulum.datetime(2025, 9, 1, tz="Africa/Johannesburg"),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
    tags=["eft", "mysql", "csv"],
) as dag:
    t_load_dims = PythonOperator(
        task_id="load_dimensions",
        python_callable=load_dims,
    )

    t_load_facts = PythonOperator(
        task_id="load_facts",
        python_callable=load_facts,
    )

    t_dq = PythonOperator(
        task_id="dq_checks",
        python_callable=dq_checks,
    )

    t_aggregate = PythonOperator(
        task_id="aggregate_daily_bank_totals",
        python_callable=aggregate_daily,
    )

    t_export_reports = PythonOperator(
        task_id="export_reports",
        python_callable=export_reports,
    )

    t_load_dims >> t_load_facts >> t_dq >> t_aggregate >> t_export_reports
