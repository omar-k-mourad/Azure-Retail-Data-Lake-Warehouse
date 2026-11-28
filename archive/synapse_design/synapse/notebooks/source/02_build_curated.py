# Synapse Spark notebook source: NB_02_BuildCurated
# Builds seller-as-store star schema; Fact grain = order_id + order_item_id.
from pyspark.sql import functions as F
from pyspark.sql.window import Window
# Synapse notebook parameter cell (pipeline overrides these values).
storageAccount = "<storage-account>"
container = "retail"
runId = "manual_run"
sa=storageAccount; cont=container; run_id=runId
base=f"abfss://{cont}@{sa}.dfs.core.windows.net"
def read(entity): return spark.read.parquet(f"{base}/processed/{entity}/")
def add_key(df, natural_col, key_col):
    w=Window.orderBy(F.col(natural_col))
    return df.dropDuplicates([natural_col]).withColumn(key_col, F.row_number().over(w).cast("long"))
customers=read("customers"); products=read("products"); sellers=read("sellers"); orders=read("orders"); items=read("order_items"); translations=read("category_translation")
# Keep natural keys unique before surrogate key assignment.
dim_customer=(add_key(customers, "customer_id", "customer_key")
 .select("customer_key","customer_id","customer_unique_id","customer_city","customer_state"))
dim_product=(add_key(products.join(translations, "product_category_name", "left"), "product_id", "product_key")
 .select("product_key","product_id","product_category_name","product_category_name_english","product_weight_g","product_length_cm","product_height_cm","product_width_cm"))
dim_store=(add_key(sellers, "seller_id", "store_key")
 .select("store_key","seller_id","seller_city","seller_state"))
order_dates=orders.select(F.to_date("order_purchase_timestamp").alias("full_date")).where(F.col("full_date").isNotNull()).distinct()
minmax=order_dates.agg(F.min("full_date").alias("mn"),F.max("full_date").alias("mx")).first()
if minmax["mn"] is None: raise ValueError("No valid order purchase dates; cannot build DimDate")
dim_date=(spark.sql(f"SELECT explode(sequence(to_date('{minmax['mn']}'),to_date('{minmax['mx']}'),interval 1 day)) AS full_date")
 .withColumn("date_key",F.date_format("full_date","yyyyMMdd").cast("int"))
 .withColumn("day_num",F.dayofmonth("full_date"))
 .withColumn("month_num",F.month("full_date"))
 .withColumn("month_name",F.date_format("full_date","MMMM"))
 .withColumn("quarter_num",F.quarter("full_date"))
 .withColumn("year_num",F.year("full_date"))
 .select("date_key","full_date","day_num","month_num","month_name","quarter_num","year_num"))
order_subset=orders.select("order_id","customer_id","order_purchase_timestamp","order_status")
fact=(items.join(order_subset,"order_id","left")
 .join(dim_product.select("product_id","product_key"),"product_id","left")
 .join(dim_customer.select("customer_id","customer_key"),"customer_id","left")
 .join(dim_store.select("seller_id","store_key"),"seller_id","left")
 .withColumn("date_key",F.date_format(F.to_timestamp("order_purchase_timestamp"),"yyyyMMdd").cast("int"))
 .select("order_id","order_item_id","product_key","customer_key","store_key","date_key",F.col("price").cast("decimal(18,2)").alias("sales_amount"),F.col("freight_value").cast("decimal(18,2)").alias("freight_value"),"order_status"))
# Write to run-scoped staging first. Publication notebook promotes only after checks.
run_root=f"{base}/curated/_staging/{run_id}"
for name,df in [("dim_customer",dim_customer),("dim_product",dim_product),("dim_store",dim_store),("dim_date",dim_date),("fact_sales",fact)]:
    df.write.mode("overwrite").parquet(f"{run_root}/{name}/")
print({"run_id":run_id,"dim_customer":dim_customer.count(),"dim_product":dim_product.count(),"dim_store":dim_store.count(),"dim_date":dim_date.count(),"fact_sales":fact.count()})
