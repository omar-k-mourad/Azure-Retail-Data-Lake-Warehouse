# Databricks notebook source
# MAGIC %md
# MAGIC # NB_01 — Raw → Processed (PySpark, Delta)
# MAGIC
# MAGIC **Phase 1 requirements:** FR-05 (clean and standardise with PySpark), FR-06 (columnar format), FR-03 (raw is read-only).
# MAGIC
# MAGIC * Reads the 9 original Olist CSV files from the immutable `raw` container (the cluster identity has **read-only** access there).
# MAGIC * Applies the same standardisation as the reference pipeline (`src/retail_dwh/transform.py::clean_entity`): trimmed strings, typed numerics, UTC timestamps.
# MAGIC * Writes one Delta table per entity to `processed/delta/<entity>` with `overwrite` → re-running is idempotent (ACID replace, no duplicates).
# MAGIC * Parameters come from Data Factory (`run_id`, `storage_account`, `simulate_failure`).

# COMMAND ----------

dbutils.widgets.text("storage_account", "depiretaildata2026")
dbutils.widgets.text("run_id", "manual")
dbutils.widgets.text("simulate_failure", "false")
storage_account = dbutils.widgets.get("storage_account")
run_id = dbutils.widgets.get("run_id")
simulate_failure = dbutils.widgets.get("simulate_failure").lower() == "true"

spark.conf.set("spark.sql.session.timeZone", "UTC")


def lake(container: str, path: str = "") -> str:
    return f"abfss://{container}@{storage_account}.dfs.core.windows.net/{path}".rstrip("/")


ENTITIES = {
    "customers": "olist_customers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
    "reviews": "olist_order_reviews_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}
if simulate_failure:
    # Handled-failure demo (FR-13): point one entity at a file that does not exist.
    ENTITIES["orders"] = "olist_orders_dataset_MISSING.csv"

# COMMAND ----------

from pyspark.sql import functions as F

TIMESTAMPS = {
    "orders": ["order_purchase_timestamp", "order_approved_at", "order_delivered_carrier_date",
               "order_delivered_customer_date", "order_estimated_delivery_date"],
    "order_items": ["shipping_limit_date"],
    "reviews": ["review_creation_date", "review_answer_timestamp"],
}
INTEGERS = {
    "customers": ["customer_zip_code_prefix"],
    "sellers": ["seller_zip_code_prefix"],
    "geolocation": ["geolocation_zip_code_prefix"],
    "order_items": ["order_item_id"],
    "payments": ["payment_sequential", "payment_installments"],
    "reviews": ["review_score"],
}
DOUBLES = {
    "order_items": ["price", "freight_value"],
    "payments": ["payment_value"],
    "geolocation": ["geolocation_lat", "geolocation_lng"],
    "products": ["product_name_lenght", "product_description_lenght", "product_photos_qty",
                 "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm"],
}


def read_raw(filename: str):
    # multiLine keeps review comments with embedded newlines intact and keeps the file
    # in ONE partition, so _source_row preserves the original file order (needed for
    # the deterministic keep-first duplicate policy in NB_02).
    return (spark.read.option("header", True).option("multiLine", True).option("escape", '"')
            .option("inferSchema", False).csv(lake("raw", filename))
            .withColumn("_source_row", F.monotonically_increasing_id()))


def clean(entity: str, df):
    for name, dtype in df.dtypes:
        if dtype == "string":
            df = df.withColumn(name, F.trim(F.col(name)))
            df = df.withColumn(name, F.when(F.col(name) == "", None).otherwise(F.col(name)))
    for col in TIMESTAMPS.get(entity, []):
        df = df.withColumn(col, F.to_timestamp(col))
    for col in INTEGERS.get(entity, []):
        df = df.withColumn(col, F.col(col).cast("int"))
    for col in DOUBLES.get(entity, []):
        df = df.withColumn(col, F.col(col).cast("double"))
    return df

# COMMAND ----------

counts = []
for entity, filename in ENTITIES.items():
    raw = read_raw(filename)
    raw_rows = raw.count()
    processed = clean(entity, raw)
    target = lake("processed", f"delta/{entity}")
    processed.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(target)
    processed_rows = spark.read.format("delta").load(target).count()   # read back, independent count
    counts.append((run_id, entity, raw_rows, processed_rows, raw_rows == processed_rows))
    print(f"{entity:<22} raw={raw_rows:>8}  processed={processed_rows:>8}")

result = spark.createDataFrame(counts, "run_id string, entity string, raw_rows long, processed_rows long, raw_equals_processed boolean") \
    .withColumn("recorded_at_utc", F.current_timestamp())
result.write.format("delta").mode("append").save(lake("audit", "databricks/layer_counts_raw_processed"))
bad = [c for c in counts if not c[4]]
if bad:
    raise RuntimeError(f"Raw/processed row counts differ: {bad}")
dbutils.notebook.exit(f"OK: {len(counts)} entities processed")
