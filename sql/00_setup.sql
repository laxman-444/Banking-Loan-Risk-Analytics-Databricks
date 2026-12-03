-- Run once in a Databricks SQL cell / notebook
CREATE CATALOG IF NOT EXISTS banking;
CREATE SCHEMA  IF NOT EXISTS banking.default;
CREATE SCHEMA  IF NOT EXISTS banking.banking_schema;
CREATE VOLUME  IF NOT EXISTS banking.banking_schema.landing;

-- Then upload the 4 CSV files from /data into:
-- /Volumes/banking/banking_schema/landing/
