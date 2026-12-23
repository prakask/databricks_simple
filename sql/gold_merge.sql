-- Gold MERGE. Recomputes only the (order_date, currency) keys touched by this
-- batch, so replaying a batch cannot double-count revenue.
-- `gold_affected` is a temp view of touched keys. {catalog} is filled in by the job.
MERGE INTO {catalog}.gold.daily_revenue AS t
USING (
  SELECT
    s.order_date,
    s.currency,
    SUM(CASE WHEN s.status <> 'cancelled' THEN s.amount ELSE 0 END) AS gross_revenue,
    COUNT(*)                                                        AS orders_total,
    SUM(CASE WHEN s.status = 'completed' THEN 1 ELSE 0 END)         AS completed_orders
  FROM {catalog}.silver.orders AS s
  WHERE (s.order_date, s.currency) IN (
    SELECT order_date, currency FROM gold_affected
  )
  GROUP BY s.order_date, s.currency
) AS s
  ON  t.order_date = s.order_date
  AND t.currency   = s.currency
WHEN MATCHED THEN
  UPDATE SET *
WHEN NOT MATCHED THEN
  INSERT *;
