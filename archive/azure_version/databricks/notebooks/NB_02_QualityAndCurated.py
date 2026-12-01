# Databricks notebook source
# MAGIC %md
# MAGIC # NB_02 — Data quality gate → Curated star schema (PySpark, Delta)
# MAGIC
# MAGIC **Phase 1 requirements:** FR-07 (star schema + surrogate keys), FR-08 (Dim Date), FR-11 (DQ rules, logging, quarantine),
# MAGIC FR-17 (partitioned fact), FR-18 (Delta + Z-ordering), NFR-04 (safe re-runs).
# MAGIC
# MAGIC Same semantics as the reference pipeline (`src/retail_dwh/pipeline.py`):
# MAGIC * 38 rules, evaluated **sequentially per entity** (rejects are disjoint; first failure wins).
# MAGIC   `CRITICAL` / `HIGH` failing rows are **rejected** (removed), `WARN` rows are **flagged** but kept.
# MAGIC * Duplicate policy: keep the first row in source-file order (`_source_row`).
# MAGIC * **Publication gate:** any CRITICAL failure → nothing is published, the notebook fails, Data Factory runs its failure branch.
# MAGIC * **Stable surrogate keys:** natural keys already published keep their key (read from the published curated layer); new members get `max + 1`.
# MAGIC * Output: `curated/delta/<table>`; Fact Sales partitioned by `year`, `month` and Z-ordered by `product_key`.

# COMMAND ----------

dbutils.widgets.text("storage_account", "depiretaildata2026")
dbutils.widgets.text("run_id", "manual")
storage_account = dbutils.widgets.get("storage_account")
run_id = dbutils.widgets.get("run_id")
spark.conf.set("spark.sql.session.timeZone", "UTC")

from functools import reduce
from pyspark.sql import DataFrame, Window, functions as F


def lake(container: str, path: str = "") -> str:
    return f"abfss://{container}@{storage_account}.dfs.core.windows.net/{path}".rstrip("/")


ENTITIES = ["customers", "geolocation", "order_items", "payments", "reviews", "orders",
            "products", "sellers", "category_translation"]
frames = {e: spark.read.format("delta").load(lake("processed", f"delta/{e}")) for e in ENTITIES}

# COMMAND ----------

# MAGIC %md ## Rule helpers (each returns a boolean Column: True = row passes)

# COMMAND ----------

BR_STATES = ["AC", "AL", "AP", "AM", "BA", "CE", "DF", "ES", "GO", "MA", "MT", "MS", "MG", "PA",
             "PB", "PR", "PE", "PI", "RJ", "RN", "RS", "RO", "RR", "SC", "SP", "SE", "TO"]
ORDER_STATUSES = ["created", "approved", "invoiced", "processing", "shipped", "delivered", "canceled", "unavailable"]
PAYMENT_TYPES = ["credit_card", "boleto", "voucher", "debit_card", "not_defined"]


def not_null(c):
    return F.col(c).isNotNull() & (F.trim(F.col(c).cast("string")) != "")


def nonneg(c):
    return F.col(c).isNotNull() & (F.col(c) >= 0)


def opt_nonneg(c):
    return F.col(c).isNull() | (F.col(c) >= 0)


def in_range(c, lo, hi):
    return F.col(c).isNotNull() & F.col(c).between(lo, hi)


def in_set(c, values):
    return F.col(c).isin(values) & F.col(c).isNotNull()


def within(c, lo, hi):
    return F.col(c).isNull() | F.col(c).between(lo, hi)


def not_before(earlier, later):
    return F.col(earlier).isNull() | F.col(later).isNull() | (F.col(later) >= F.col(earlier))


def unique_by(*cols):
    # marker column computed below: _dup_rank == 1 keeps the first occurrence in source order
    return ("UNIQUE", list(cols))


ROW_RULES = [
    ("order_items", "DQ01", "Order ID is not null", not_null("order_id"), "CRITICAL"),
    ("order_items", "DQ02", "Order item ID is not null", not_null("order_item_id"), "CRITICAL"),
    ("order_items", "DQ03", "Order item business key is unique", unique_by("order_id", "order_item_id"), "CRITICAL"),
    ("order_items", "DQ04", "Price is numeric and non-negative", nonneg("price"), "HIGH"),
    ("order_items", "DQ05", "Freight is numeric and non-negative", nonneg("freight_value"), "HIGH"),
    ("orders", "DQ06", "Order ID is not null", not_null("order_id"), "CRITICAL"),
    ("orders", "DQ07", "Order ID is unique", unique_by("order_id"), "CRITICAL"),
    ("reviews", "DQ08", "Review score is between 1 and 5", in_range("review_score", 1, 5), "HIGH"),
    ("products", "DQ09", "Product ID is not null", not_null("product_id"), "CRITICAL"),
    ("customers", "DQ10", "Customer ID is not null", not_null("customer_id"), "CRITICAL"),
    ("sellers", "DQ11", "Seller ID is not null", not_null("seller_id"), "CRITICAL"),
    ("payments", "DQ12", "Payment value is numeric and non-negative", nonneg("payment_value"), "HIGH"),
    ("orders", "DQ17", "Purchase timestamp is valid and present", F.col("order_purchase_timestamp").isNotNull(), "CRITICAL"),
    ("orders", "DQ18", "Customer delivery date is not before purchase date", not_before("order_purchase_timestamp", "order_delivered_customer_date"), "HIGH"),
    ("products", "DQ22", "Product natural key is unique", unique_by("product_id"), "CRITICAL"),
    ("customers", "DQ23", "Customer natural key is unique", unique_by("customer_id"), "CRITICAL"),
    ("sellers", "DQ24", "Seller natural key is unique", unique_by("seller_id"), "CRITICAL"),
    ("category_translation", "DQ25", "Category translation key is unique", unique_by("product_category_name"), "CRITICAL"),
    ("payments", "DQ27", "Payment business key is unique", unique_by("order_id", "payment_sequential"), "CRITICAL"),
    ("payments", "DQ28", "Payment type is in the allowed domain", in_set("payment_type", PAYMENT_TYPES), "HIGH"),
    ("payments", "DQ29", "Payment installments is at least 1", F.col("payment_installments") >= 1, "WARN"),
    ("reviews", "DQ30", "Review business key (review_id, order_id) is unique", unique_by("review_id", "order_id"), "CRITICAL"),
    ("orders", "DQ31", "Order status is in the allowed domain", in_set("order_status", ORDER_STATUSES), "HIGH"),
    ("orders", "DQ32", "Carrier hand-off date is not before purchase date", not_before("order_purchase_timestamp", "order_delivered_carrier_date"), "WARN"),
    ("customers", "DQ33", "Customer state is a valid Brazilian UF code", in_set("customer_state", BR_STATES), "HIGH"),
    ("sellers", "DQ34", "Seller state is a valid Brazilian UF code", in_set("seller_state", BR_STATES), "HIGH"),
    ("products", "DQ35", "Product weight and dimensions are non-negative when present",
     opt_nonneg("product_weight_g") & opt_nonneg("product_length_cm") & opt_nonneg("product_height_cm") & opt_nonneg("product_width_cm"), "HIGH"),
    ("geolocation", "DQ36", "Geolocation zip prefix is not null", not_null("geolocation_zip_code_prefix"), "HIGH"),
    ("geolocation", "DQ37", "Geolocation coordinates fall inside Brazil's bounding box",
     within("geolocation_lat", -34.0, 5.5) & within("geolocation_lng", -74.0, -34.0), "WARN"),
]
REF_RULES = [  # child, id, name, child_col, parent, parent_col, severity, optional
    ("order_items", "DQ13", "Product reference exists", "product_id", "products", "product_id", "CRITICAL", False),
    ("order_items", "DQ14", "Seller reference exists", "seller_id", "sellers", "seller_id", "CRITICAL", False),
    ("orders", "DQ15", "Customer reference exists", "customer_id", "customers", "customer_id", "CRITICAL", False),
    ("order_items", "DQ19", "Order item order reference exists", "order_id", "orders", "order_id", "CRITICAL", False),
    ("payments", "DQ20", "Payment order reference exists", "order_id", "orders", "order_id", "CRITICAL", False),
    ("reviews", "DQ21", "Review order reference exists", "order_id", "orders", "order_id", "CRITICAL", False),
    ("products", "DQ38", "Product category has an English translation when present",
     "product_category_name", "category_translation", "product_category_name", "WARN", True),
]

# COMMAND ----------

# MAGIC %md ## Rule engine

# COMMAND ----------

results, rejects = [], []


def evaluate(entity: str, df: DataFrame, rule_id: str, name: str, check, severity: str) -> DataFrame:
    if isinstance(check, tuple) and check[0] == "UNIQUE":
        w = Window.partitionBy(*check[1]).orderBy("_source_row")
        df = df.withColumn("_dq_pass", F.row_number().over(w) == 1)
    else:
        df = df.withColumn("_dq_pass", F.coalesce(check, F.lit(False)))
    # no df.cache(): serverless compute does not support caching; the counts recompute from Delta (small data)
    total, failed = df.count(), df.filter(~F.col("_dq_pass")).count()
    results.append((run_id, entity, rule_id, name, severity, "PASS" if failed == 0 else "FAIL",
                    total, failed, total - failed, round(failed / total * 100, 4) if total else 0.0))
    if failed:
        rej = df.filter(~F.col("_dq_pass")).drop("_dq_pass")
        payload = F.to_json(F.struct(*[F.col(c) for c in rej.columns if c != "_source_row"]))
        rejects.append(rej.select(F.lit(run_id).alias("dq_run_id"), F.lit(entity).alias("dq_entity"),
                                  F.lit(rule_id).alias("dq_rule_id"), F.lit(name).alias("dq_rule_name"),
                                  F.lit(severity).alias("dq_severity"),
                                  F.lit("FLAGGED" if severity == "WARN" else "REJECTED").alias("dq_action"),
                                  payload.alias("record_json")))
    kept = df if severity == "WARN" else df.filter(F.col("_dq_pass"))
    return kept.drop("_dq_pass")


clean = dict(frames)
for entity, rule_id, name, check, severity in ROW_RULES:
    clean[entity] = evaluate(entity, clean[entity], rule_id, name, check, severity)
for child, rule_id, name, ccol, parent, pcol, severity, optional in REF_RULES:
    keys = clean[parent].select(F.col(pcol).alias("_pk")).where(F.col("_pk").isNotNull()).distinct()
    joined = clean[child].join(keys, clean[child][ccol] == keys["_pk"], "left") \
        .withColumn("_ref_ok", F.col("_pk").isNotNull() | (F.lit(optional) & F.col(ccol).isNull())).drop("_pk")
    clean[child] = evaluate(child, joined, rule_id, name, F.col("_ref_ok"), severity).drop("_ref_ok")

# COMMAND ----------

# MAGIC %md ## Dimensions with stable surrogate keys

# COMMAND ----------


def published_keys(table: str, natural: str, surrogate: str):
    try:
        return spark.read.parquet(lake("curated", f"{table}/data.parquet")).select(natural, surrogate)
    except Exception:
        return None  # initial load: no previously published keys


def with_stable_keys(df: DataFrame, table: str, natural: str, surrogate: str) -> DataFrame:
    df = df.dropDuplicates([natural]) if "_source_row" not in df.columns else \
        df.withColumn("_r", F.row_number().over(Window.partitionBy(natural).orderBy("_source_row"))) \
          .filter("_r = 1").drop("_r")
    prev = published_keys(table, natural, surrogate)
    if prev is None:
        return df.withColumn(surrogate, F.row_number().over(Window.orderBy("_source_row")).cast("long"))
    max_key = prev.agg(F.max(surrogate)).first()[0] or 0
    joined = df.join(prev, natural, "left")
    new_rank = F.row_number().over(Window.partitionBy(F.col(surrogate).isNull()).orderBy("_source_row"))
    return joined.withColumn(surrogate, F.when(F.col(surrogate).isNull(), F.lit(max_key) + new_rank)
                             .otherwise(F.col(surrogate)).cast("long"))


products = clean["products"].join(clean["category_translation"].drop("_source_row"), "product_category_name", "left")
dim_product = with_stable_keys(products, "dim_product", "product_id", "product_key")
dim_customer = with_stable_keys(clean["customers"], "dim_customer", "customer_id", "customer_key")
dim_store = with_stable_keys(clean["sellers"], "dim_store", "seller_id", "store_key")

bounds = clean["orders"].agg(F.to_date(F.min("order_purchase_timestamp")).alias("lo"),
                             F.to_date(F.max("order_purchase_timestamp")).alias("hi"))
dim_date = (bounds.select(F.explode(F.sequence("lo", "hi")).alias("full_date"))
            .select(F.date_format("full_date", "yyyyMMdd").cast("long").alias("date_key"), "full_date",
                    F.dayofmonth("full_date").alias("day"), F.month("full_date").alias("month"),
                    F.date_format("full_date", "MMMM").alias("month_name"),
                    F.quarter("full_date").alias("quarter"), F.year("full_date").alias("year")))

# COMMAND ----------

# MAGIC %md ## Fact Sales (grain: one row per order_id + order_item_id)

# COMMAND ----------

items = clean["order_items"]
fact = (items.join(clean["orders"].select("order_id", "customer_id", "order_purchase_timestamp", "order_status"), "order_id", "left")
        .join(dim_product.select("product_id", "product_key"), "product_id", "left")
        .join(dim_customer.select("customer_id", "customer_key"), "customer_id", "left")
        .join(dim_store.select("seller_id", "store_key"), "seller_id", "left")
        .withColumn("_dk", F.date_format("order_purchase_timestamp", "yyyyMMdd").cast("long"))
        # left join keeps unmatched rows (date_key = null) so DQ16 rejects them visibly
        .join(dim_date.select(F.col("date_key")), F.col("_dk") == F.col("date_key"), "left").drop("_dk")
        .select("_source_row", "order_id", "order_item_id", "product_key", "customer_key", "store_key", "date_key",
                F.col("price").alias("sales_amount"), "freight_value", "order_status"))
expected = items.count()
if fact.count() != expected:
    raise RuntimeError(f"Fact row conservation failed: expected {expected}, got {fact.count()}")
fk_ok = reduce(lambda a, b: a & b, [F.col(c).isNotNull() for c in ["product_key", "customer_key", "store_key", "date_key"]])
fact = evaluate("fact_sales", fact, "DQ16", "All fact dimension keys resolve", fk_ok, "CRITICAL")
fact = evaluate("fact_sales", fact, "DQ26", "Fact grain is unique by order and item", unique_by("order_id", "order_item_id"), "CRITICAL")

# COMMAND ----------

# MAGIC %md ## Evidence + publication gate

# COMMAND ----------

res = spark.createDataFrame(results, "run_id string, entity string, rule_id string, rule_name string, severity string, "
                            "status string, input_rows long, failed_rows long, passed_rows long, failure_rate_pct double") \
    .withColumn("executed_at_utc", F.current_timestamp())
res.write.format("delta").mode("append").save(lake("audit", "databricks/quality_results"))
if rejects:
    reduce(DataFrame.unionByName, rejects).withColumn("recorded_at_utc", F.current_timestamp()) \
        .write.format("delta").mode("append").partitionBy("dq_run_id").save(lake("audit", "databricks/quarantine"))
display(res.orderBy("rule_id"))

critical = [r for r in results if r[5] == "FAIL" and r[4] == "CRITICAL"]
if critical:
    # Fail closed: nothing below runs, the curated Delta tables keep their last good version.
    raise RuntimeError(f"FAILED_QUALITY: critical rules failed {[r[2] for r in critical]}; curated not published")

# COMMAND ----------

tables = {"dim_product": dim_product, "dim_customer": dim_customer, "dim_store": dim_store, "dim_date": dim_date}
for name, df in tables.items():
    df.drop("_source_row").write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .save(lake("curated", f"delta/{name}"))

fact_out = (fact.drop("_source_row")
            .withColumn("year", (F.col("date_key") / 10000).cast("int"))
            .withColumn("month", ((F.col("date_key") / 100) % 100).cast("int")))
fact_path = lake("curated", "delta/fact_sales")
fact_out.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .partitionBy("year", "month").save(fact_path)                      # FR-17
spark.sql(f"OPTIMIZE delta.`{fact_path}` ZORDER BY (product_key)")    # FR-18

summary = {r[2]: r[5] for r in results}
dbutils.notebook.exit(f"PUBLISHED: {len(results)} rules, {sum(1 for r in results if r[5] == 'FAIL')} failed (non-critical)")
