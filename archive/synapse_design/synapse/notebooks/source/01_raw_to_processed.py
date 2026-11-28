# Synapse Spark notebook source: NB_01_RawToProcessed
# Parameters: storageAccount, container, runId
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, DoubleType

# Synapse notebook parameter cell (pipeline overrides these values).
storageAccount = "<storage-account>"
container = "retail"
runId = "manual_run"
storage_account = storageAccount
run_id = runId
base = f"abfss://{container}@{storage_account}.dfs.core.windows.net"
entities = {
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
date_cols = {
    "orders": ["order_purchase_timestamp", "order_approved_at", "order_delivered_carrier_date", "order_delivered_customer_date", "order_estimated_delivery_date"],
    "order_items": ["shipping_limit_date"],
    "reviews": ["review_creation_date", "review_answer_timestamp"],
}
for entity, filename in entities.items():
    source = f"{base}/raw/olist/{entity}/{filename}"
    df = spark.read.option("header", True).option("escape", '"').csv(source)
    for c in df.columns:
        if df.schema[c].dataType.simpleString() == "string":
            df = df.withColumn(c, F.trim(F.col(c)))
    for c in date_cols.get(entity, []):
        df = df.withColumn(c, F.to_timestamp(F.col(c)))
    if entity == "order_items":
        df = df.withColumn("order_item_id", F.col("order_item_id").cast(IntegerType()))
        for c in ["price", "freight_value"]: df = df.withColumn(c, F.col(c).cast(DoubleType()))
    elif entity == "payments":
        for c in ["payment_value"]: df = df.withColumn(c, F.col(c).cast(DoubleType()))
        for c in ["payment_installments", "payment_sequential"]: df = df.withColumn(c, F.col(c).cast(IntegerType()))
    elif entity == "reviews":
        df = df.withColumn("review_score", F.col("review_score").cast(IntegerType()))
    elif entity == "products":
        for c in ["product_name_lenght", "product_description_lenght", "product_photos_qty", "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm"]:
            if c in df.columns: df = df.withColumn(c, F.col(c).cast(IntegerType()))
    target = f"{base}/processed/{entity}/"
    df.write.mode("overwrite").parquet(target)
    print(f"{entity}: {df.count()} rows -> {target}")
print(f"NB_01 complete; run_id={run_id}")
