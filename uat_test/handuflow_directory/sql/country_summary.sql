SELECT
    country,
    COUNT(*) AS customers,
    SUM(CAST(is_active AS INT)) AS active_customers,
    SUM(balance) AS total_balance
FROM uat_target.customers_cdc
GROUP BY country
