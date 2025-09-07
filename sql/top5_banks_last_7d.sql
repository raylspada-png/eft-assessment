-- Author: Rayleen Padayachee
-- Assessment: EFT Pipeline (Airflow + MySQL + Power BI)
-- Date: 2025-09-07

-- Top 5 banks by transaction volume in the last 7 days
SELECT
    b.BankName,
    SUM(ft.Amount) AS total_volume
FROM fact_transactions ft
JOIN dim_banks b   ON b.BankID = ft.BankID
JOIN dim_date d    ON d.DateID = ft.DateID
WHERE d.Date >= (SELECT DATE_SUB(MAX(Date), INTERVAL 6 DAY) FROM dim_date)
GROUP BY b.BankName
ORDER BY total_volume DESC
LIMIT 5;
