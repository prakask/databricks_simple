"""Databricks job: Bronze (Auto Loader) -> Silver (MERGE INTO) -> Gold (MERGE INTO).

Runs as a Python task on Databricks Runtime with Delta Lake and Unity Catalog.
`spark` is provided by the runtime. Business rules match pipeline/core.py.

Job parameters (Spark conf, with defaults):
  pipeline.catalog   catalog name            (default: pipeline_demo)
  pipeline.landing   landing volume path     (default: /Volumes/pipeline_demo/bronze/landing/orders)
"""

from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

CATALOG = spark.conf.get("pipeline.catalog", "pipeline_demo")
LANDING = spark.conf.get("pipeline.landing", f"/Volumes/{CATALOG}/bronze/landing/orders")
CHECKPOINTS = f"/Volumes/{CATALOG}/bronze/_checkpoints/orders"
SQL_DIR = Path(__file__).resolve().parent.parent / "sql"


def render_sql(name: str) -> str:
    """Load a .sql file and fill in the catalog name."""
    return (SQL_DIR / name).read_text(encoding="utf-8").replace("{catalog}", CATALOG)


def run_ddl() -> None:
    for statement in render_sql("ddl.sql").split(";"):
        if statement.strip():
            spark.sql(statement)


def run_bronze() -> None:
    """Auto Loader picks up only new files. availableNow processes the backlog, then stops."""
    (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", f"{CHECKPOINTS}/schema")
        .option("cloudFiles.inferColumnTypes", "false")  # keep everything as strings in bronze
        .load(LANDING)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .writeStream.option("checkpointLocation", f"{CHECKPOINTS}/bronze")
        .trigger(availableNow=True)
        .toTable(f"{CATALOG}.bronze.orders")
        .awaitTermination()
    )


def clean_batch(bronze: DataFrame) -> DataFrame:
    """Silver step 1 and 2: type, validate and keep one row per order_id."""
    bronze.createOrReplaceTempView("bronze_batch")
    return spark.sql("""
        WITH typed AS (
          SELECT
            trim(order_id)                           AS order_id,
            trim(customer_id)                        AS customer_id,
            try_cast(amount AS DECIMAL(18,2))        AS amount,
            upper(coalesce(currency, 'USD'))         AS currency,
            lower(trim(status))                      AS status,
            try_cast(created_at AS TIMESTAMP)        AS created_at,
            try_cast(updated_at AS TIMESTAMP)        AS updated_at,
            _ingested_at,
            _source_file
          FROM bronze_batch
        ),
        valid AS (
          SELECT * FROM typed
          WHERE order_id IS NOT NULL
            AND amount IS NOT NULL AND amount >= 0
            AND created_at IS NOT NULL
            AND updated_at IS NOT NULL
            AND status IN ('placed', 'shipped', 'completed', 'cancelled')
        ),
        ranked AS (
          SELECT *,
            row_number() OVER (
              PARTITION BY order_id
              ORDER BY updated_at DESC, _ingested_at DESC, _source_file DESC
            ) AS rn
          FROM valid
        )
        SELECT order_id, customer_id, amount, currency, status,
               to_date(created_at) AS order_date, created_at, updated_at
        FROM ranked
        WHERE rn = 1
    """)


def silver_gold_batch(bronze: DataFrame, batch_id: int) -> None:
    """foreachBatch handler: Silver MERGE, then Gold MERGE for the keys it touched."""
    clean = clean_batch(bronze)
    if clean.isEmpty():
        return

    clean.createOrReplaceTempView("silver_batch")
    spark.sql(render_sql("silver_merge.sql"))

    clean.select("order_date", "currency").distinct().createOrReplaceTempView("gold_affected")
    spark.sql(render_sql("gold_merge.sql"))


def run_silver_gold() -> None:
    """Stream new rows from the bronze Delta table. The checkpoint tracks what was done."""
    (
        spark.readStream.table(f"{CATALOG}.bronze.orders")
        .writeStream.foreachBatch(silver_gold_batch)
        .option("checkpointLocation", f"{CHECKPOINTS}/silver_gold")
        .trigger(availableNow=True)
        .start()
        .awaitTermination()
    )


if __name__ == "__main__":
    run_ddl()
    run_bronze()
    run_silver_gold()
