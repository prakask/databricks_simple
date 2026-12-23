# Orders pipeline: Bronze → Silver → Gold with MERGE INTO

An incremental medallion pipeline. Each landing batch flows through three layers:

| Layer | Table | Load pattern |
|---|---|---|
| Bronze | `bronze.orders` | Append-only raw data via Auto Loader. Everything is kept as text, and lineage columns are added. |
| Silver | `silver.orders` | `MERGE INTO` on `order_id`. Only the latest version of each order is kept, and bad rows are rejected. |
| Gold | `gold.daily_revenue` | `MERGE INTO` on `(order_date, currency)`. Only the keys touched by the batch are recomputed. |

## Layout

```
data/landing/            sample JSON-lines batches (second batch has updates, a stale record, bad JSON)
src/pipeline/core.py     business rules in plain Python (stdlib only)
src/pipeline/local_runner.py   runs the same flow locally with JSON state for incremental runs
sql/ddl.sql              schemas and Delta tables
sql/silver_merge.sql     Silver MERGE INTO
sql/gold_merge.sql       Gold MERGE INTO
databricks/pipeline_job.py     Databricks job: Auto Loader + foreachBatch + MERGE
tests/test_pipeline.py   unit and end-to-end tests
```

## Run locally (no Spark needed)

```bash
cd databrickspipeline
python -m unittest discover -s tests -t . -v
set PYTHONPATH=src
python -m pipeline.local_runner data/landing data/local_state
```

Run the local command a second time and it processes nothing, because each batch is recorded in state.

## Run on Databricks

1. Create a catalog (`pipeline_demo` by default), a `bronze` landing volume, and upload `data/landing/*.jsonl` to `/Volumes/pipeline_demo/bronze/landing/orders`.
2. Import the repo with Databricks Git folders, or copy `sql/` and `databricks/` into the workspace. The job locates `sql/` relative to its own file.
3. Create a Python job task on `databricks/pipeline_job.py`. Set `pipeline.catalog` and `pipeline.landing` in Spark conf if you need different values.
4. Schedule it. Each run processes only new files and new bronze rows, then stops (`availableNow`).

## Design decisions

- **Dedupe before MERGE.** Delta raises an error when several source rows match one target row. The silver batch keeps one row per `order_id` (latest `updated_at`) before the MERGE.
- **Guarded update.** `WHEN MATCHED AND s.updated_at > t.updated_at` ignores late-arriving stale records. The stale-record test covers this.
- **Gold recomputes affected keys instead of adding deltas.** Replaying a batch cannot double-count revenue. The cost is a scan of silver for those keys, which is acceptable at this size and can be narrowed with partitioning later.
- **Bronze keeps strings.** Bad values reach Silver, where they are rejected with a reason instead of being lost at ingest.
- **Idempotent.** Auto Loader checkpoints and the `availableNow` trigger mean reruns don't duplicate data.

## Snowflake / SQL mapping

| Snowflake | Databricks here |
|---|---|
| Snowpipe | Auto Loader (`cloudFiles`) |
| Stream on a raw table | Structured Streaming read from a Delta table, with a checkpoint |
| Task graph | Databricks Job with tasks, or the chained `foreachBatch` |
| `MERGE INTO ... WHEN MATCHED AND ...` | Same syntax in Delta |
| Primary key | Not enforced in Delta. The dedupe step enforces it. |

## Status

- `core.py`, `local_runner.py` and the tests: **run and passing** (11 tests, Python 3.14, stdlib only).
- `sql/*.sql` and `databricks/pipeline_job.py`: **not executed**. PySpark and Java are not installed in this environment, so the Spark SQL and Auto Loader code have not been run against a real cluster. Run the job once in a dev workspace before relying on it.
