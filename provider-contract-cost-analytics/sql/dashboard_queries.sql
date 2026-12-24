-- One dataset per query in a Databricks AI/BI dashboard
-- 1. KPI counters
SELECT SUM(paid_amount) paid, SUM(expected_amount) expected, SUM(variance_amount) variance,
       SUM(variance_amount) / SUM(expected_amount) variance_pct
FROM provider_cost.gold.fact_cost_monthly;
-- 2. Monthly trend (line)
SELECT month, SUM(paid_amount) paid, SUM(expected_amount) expected
FROM provider_cost.gold.fact_cost_monthly GROUP BY month ORDER BY month;
-- 3. Region (bar)
SELECT * FROM provider_cost.gold.cost_by_region ORDER BY paid_amount DESC;
-- 4. Top 10 providers by overpayment (table)
SELECT * FROM provider_cost.gold.cost_by_provider ORDER BY variance_amount DESC LIMIT 10;
-- 5. Service mix (bar)
SELECT * FROM provider_cost.gold.cost_by_service ORDER BY paid_amount DESC;
-- 6. Data quality, today (run as owner; readers have no access to audit)
SELECT * FROM provider_cost.audit.dq_results WHERE run_ts >= current_date() ORDER BY run_ts DESC;
