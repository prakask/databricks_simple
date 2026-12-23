-- Silver MERGE. Source `silver_batch` is already deduplicated to one row per
-- order_id (Delta MERGE fails if several source rows match one target row).
-- {catalog} is filled in by the job.
MERGE INTO {catalog}.silver.orders AS t
USING silver_batch AS s
  ON t.order_id = s.order_id
WHEN MATCHED AND s.updated_at > t.updated_at THEN
  UPDATE SET *
WHEN NOT MATCHED THEN
  INSERT *;
