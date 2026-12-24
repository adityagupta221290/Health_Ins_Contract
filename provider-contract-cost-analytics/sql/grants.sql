-- First create the group: Settings > Identity and access > Groups > report_readers
GRANT USE CATALOG ON CATALOG provider_cost TO `report_readers`;
GRANT USE SCHEMA, SELECT ON SCHEMA provider_cost.gold TO `report_readers`;

SHOW GRANTS ON SCHEMA provider_cost.gold;
SHOW GRANTS `report_readers` ON SCHEMA provider_cost.silver;  -- expect no rows

-- Other commands to practise
SHOW SCHEMAS IN provider_cost;
DESCRIBE TABLE EXTENDED provider_cost.gold.fact_cost_monthly;
COMMENT ON TABLE provider_cost.gold.fact_cost_monthly IS 'Monthly cost by provider and service';
DESCRIBE HISTORY provider_cost.gold.fact_cost_monthly;
-- REVOKE SELECT ON SCHEMA provider_cost.gold FROM `report_readers`;
