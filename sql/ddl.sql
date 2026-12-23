-- One-time setup. Run once per environment. {catalog} is filled in by the job.
CREATE SCHEMA IF NOT EXISTS {catalog}.bronze;
CREATE SCHEMA IF NOT EXISTS {catalog}.silver;
CREATE SCHEMA IF NOT EXISTS {catalog}.gold;

-- Bronze: raw, append-only, schema-on-read. Auto Loader writes here.
CREATE TABLE IF NOT EXISTS {catalog}.bronze.orders (
  order_id     STRING,
  customer_id  STRING,
  amount       STRING,      -- kept as text so bad values survive to Silver
  currency     STRING,
  status       STRING,
  created_at   STRING,
  updated_at   STRING,
  _ingested_at TIMESTAMP,
  _source_file STRING
) USING DELTA;

-- Silver: one current row per order_id, typed and validated.
CREATE TABLE IF NOT EXISTS {catalog}.silver.orders (
  order_id     STRING NOT NULL,
  customer_id  STRING,
  amount       DECIMAL(18,2) NOT NULL,
  currency     STRING,
  status       STRING NOT NULL,
  order_date   DATE,
  created_at   TIMESTAMP,
  updated_at   TIMESTAMP NOT NULL
) USING DELTA;

-- Gold: daily revenue per currency, ready for BI.
CREATE TABLE IF NOT EXISTS {catalog}.gold.daily_revenue (
  order_date        DATE NOT NULL,
  currency          STRING NOT NULL,
  gross_revenue     DECIMAL(18,2),
  orders_total      BIGINT,
  completed_orders  BIGINT
) USING DELTA;
