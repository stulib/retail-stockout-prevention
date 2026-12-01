CREATE SCHEMA IF NOT EXISTS {catalog}.raw COMMENT 'Landing volume for raw file drops';
CREATE SCHEMA IF NOT EXISTS {catalog}.bronze COMMENT 'Raw ingested records (Auto Loader)';
CREATE SCHEMA IF NOT EXISTS {catalog}.silver COMMENT 'Cleaned, typed, deduplicated records';
CREATE SCHEMA IF NOT EXISTS {catalog}.gold COMMENT 'Business-ready facts, KPIs, risk and alerts';
CREATE SCHEMA IF NOT EXISTS {catalog}.ml COMMENT 'Features, forecasts, backtests, models';
CREATE SCHEMA IF NOT EXISTS {catalog}.ops COMMENT 'Operational sync metadata (Lakebase pipelines)';
CREATE SCHEMA IF NOT EXISTS {catalog}.gov COMMENT 'Governance functions (masks, row filters)';
CREATE VOLUME IF NOT EXISTS {catalog}.raw.landing COMMENT 'Daily raw drops from POS, inventory, supplier, and weather systems';
SHOW SCHEMAS IN {catalog};
