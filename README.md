**Author:** Rayleen Padayachee  
**Date:** 2025-09-07


# EFT Assessment — Airflow + Python + SQL + Power BI

This submission implements a daily pipeline that ingests mock EFT transactions, cleans & validates them, loads MySQL, aggregates daily totals, and visualizes them in Power BI with anomaly detection.

## Repo Structure
```
eft_submission/
├─ dags/
│  └─ etl_daily_bank_totals.py            # Airflow DAG (ingest, transform, load, aggregate, export)
├─ sql/
│  ├─ top5_banks_last_7d.sql              # SQL: Top 5 banks by volume (last 7 days)
│  └─ avg_txn_value_per_customer.sql      # SQL: Average txn value per customer for a month
├─ powerbi/
│  └─ EFT_Assessment.pbix                 # (Place your saved Power BI report here)
└─ README.md
```

## What’s Implemented
- **Airflow DAG** (`etl_daily_bank_totals`): runs daily, ingests from local CSV, cleans nulls, validates types, loads to MySQL, aggregates into `daily_bank_totals`, and exports small reports.
- **Python transformations**: inside the DAG tasks `load_dims()` and `load_facts()`.
- **SQL**: queries in `sql/` folder.
- **Power BI report**: daily volume, Top-5 banks, monthly trend (MoM), anomaly detection.

## Minimal Setup (reviewer friendly)
1. **MySQL** running with a database `eft_assessment` and user `root:root` (or adjust in Airflow connection).
2. **Airflow** with a connection:
   - Conn ID: `mysql_local`
   - Conn Type: `MySQL`
   - Host: `eft-mysql` (or `127.0.0.1`), Port: `3306` (or `3307` on host)
   - Schema: `eft_assessment`
   - Login: `root`, Password: `root`

3. Place CSV data under the Airflow paths:
   - `/usr/local/airflow/include/data/dim/Dim*.csv`
   - `/usr/local/airflow/include/data/fact/FactTransactions_*.csv`

4. Trigger the DAG:
   ```bash
   airflow dags trigger etl_daily_bank_totals
   ```

5. Verify rows:
   ```sql
   SELECT COUNT(*) FROM fact_transactions;
   SELECT COUNT(*) FROM daily_bank_totals;
   ```

6. Open **Power BI** and connect:
   - Server: `127.0.0.1:3307`
   - Database: `eft_assessment`
   - User: `root`, Password: `root`
   - Load: `dim_*`, `fact_transactions`, `daily_bank_totals`
