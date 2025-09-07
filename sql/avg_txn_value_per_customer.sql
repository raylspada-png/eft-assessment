-- Author: Rayleen Padayachee
-- Assessment: EFT Pipeline (Airflow + MySQL + Power BI)
-- Date: 2025-09-07

-- Average transaction value per customer for a given month
-- Inputs (set these before running): @yr, @mo
SET @yr = YEAR(CURDATE());   -- e.g., 2025
SET @mo = MONTH(CURDATE());  -- e.g., 9

-- Per-customer averages for the month
SELECT
    c.CustomerID,
    AVG(ft.Amount) AS avg_txn_value
FROM fact_transactions ft
JOIN dim_accounts  a ON a.AccountID  = ft.AccountID
JOIN dim_customers c ON c.CustomerID = a.CustomerID
JOIN dim_date      d ON d.DateID     = ft.DateID
WHERE YEAR(d.Date) = @yr AND MONTH(d.Date) = @mo
GROUP BY c.CustomerID
ORDER BY c.CustomerID;

-- Overall average across customers for that month (optional)
SELECT AVG(x.avg_txn_value) AS avg_per_customer_month
FROM (
  SELECT c.CustomerID, AVG(ft.Amount) AS avg_txn_value
  FROM fact_transactions ft
  JOIN dim_accounts  a ON a.AccountID  = ft.AccountID
  JOIN dim_customers c ON c.CustomerID = a.CustomerID
  JOIN dim_date      d ON d.DateID     = ft.DateID
  WHERE YEAR(d.Date) = @yr AND MONTH(d.Date) = @mo
  GROUP BY c.CustomerID
) x;
