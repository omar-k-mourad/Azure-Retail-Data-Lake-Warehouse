"""Optional Synapse Spark implementation starter.
Install the 'spark' extra and run inside a Spark-enabled environment.
This module is intentionally separate from the local pandas reference pipeline.
"""

def clean_order_items_spark(spark, raw_path: str, processed_path: str):
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType, IntegerType
    df = spark.read.option("header", True).csv(raw_path)
    df = (df
        .withColumn("order_item_id", F.col("order_item_id").cast(IntegerType()))
        .withColumn("price", F.col("price").cast(DoubleType()))
        .withColumn("freight_value", F.col("freight_value").cast(DoubleType()))
        .withColumn("order_id", F.trim(F.col("order_id")))
        .withColumn("product_id", F.trim(F.col("product_id")))
        .withColumn("seller_id", F.trim(F.col("seller_id"))))
    df.write.mode("overwrite").parquet(processed_path)
    return processed_path
