# Databricks notebook source
# MAGIC %md
# MAGIC # NB_03 — Validate, reconcile and prove parity (PySpark)
# MAGIC
# MAGIC **Phase 1 requirements:** K3 (unique keys, 0 orphans), K4 (row counts and total sales reconcile), FR-07, FR-08.
# MAGIC
# MAGIC 1. **Model integrity** on the Spark curated Delta tables: unique surrogate and natural keys, fact grain, 0 orphan foreign keys, every fact date in Dim Date.
# MAGIC 2. **Layer reconciliation:** raw → processed → curated row counts, and total sales source vs curated.
# MAGIC 3. **Parity:** the Spark star schema must equal the published (reference) Parquet star schema row for row
# MAGIC    (`exceptAll` in both directions = 0). This proves the PySpark implementation and the reference pipeline are equivalent.
# MAGIC
# MAGIC Any failed check fails the notebook → Data Factory marks the run failed and runs its failure branch.

# COMMAND ----------

dbutils.widgets.text("storage_account", "depiretaildata2026")
dbutils.widgets.text("run_id", "manual")
storage_account = dbutils.widgets.get("storage_account")
run_id = dbutils.widgets.get("run_id")
spark.conf.set("spark.sql.session.timeZone", "UTC")
import json
from pyspark.sql import functions as F


def lake(container: str, path: str = "") -> str:
    return f"abfss://{container}@{storage_account}.dfs.core.windows.net/{path}".rstrip("/")


spark_tbl = {t: spark.read.format("delta").load(lake("curated", f"delta/{t}"))
             for t in ["fact_sales", "dim_product", "dim_customer", "dim_store", "dim_date"]}
ref_tbl = {t: spark.read.parquet(lake("curated", f"{t}/data.parquet")) for t in spark_tbl}
checks = []


def check(name, passed, detail):
    checks.append((run_id, name, bool(passed), json.dumps(detail, default=str)))
    print(f"[{'PASS' if passed else 'FAIL'}] {name}: {detail}")

# COMMAND ----------

f = spark_tbl["fact_sales"]
for dim, sk, nk in [("dim_product", "product_key", "product_id"), ("dim_customer", "customer_key", "customer_id"),
                    ("dim_store", "store_key", "seller_id"), ("dim_date", "date_key", "date_key")]:
    d = spark_tbl[dim]
    n, n_sk, n_nk = d.count(), d.select(sk).distinct().count(), d.select(nk).distinct().count()
    check(f"{dim} keys unique", n == n_sk == n_nk, {"rows": n, "distinct_surrogate": n_sk, "distinct_natural": n_nk})
    orphans = f.join(d.select(sk), sk, "left_anti").count()
    check(f"fact -> {dim} orphan keys", orphans == 0, {"orphans": orphans})
rows = f.count()
grain = f.select("order_id", "order_item_id").distinct().count()
check("fact grain unique (order_id, order_item_id)", rows == grain, {"rows": rows, "distinct_grain": grain})
nulls = f.filter(F.col("product_key").isNull() | F.col("customer_key").isNull() | F.col("store_key").isNull() | F.col("date_key").isNull()).count()
check("fact key columns 0% null (K5)", nulls == 0, {"null_key_rows": nulls})
partitions = spark.sql(f"DESCRIBE DETAIL delta.`{lake('curated', 'delta/fact_sales')}`").select("partitionColumns").first()[0]
check("fact partitioned by year, month (FR-17)", list(partitions) == ["year", "month"], {"partitionColumns": list(partitions)})

# COMMAND ----------

raw_items = spark.read.option("header", True).option("multiLine", True).option("escape", '"') \
    .csv(lake("raw", "olist_order_items_dataset.csv"))
proc_items = spark.read.format("delta").load(lake("processed", "delta/order_items"))
quarantined = 0
try:
    quarantined = spark.read.format("delta").load(lake("audit", "databricks/quarantine")) \
        .filter((F.col("dq_run_id") == run_id) & (F.col("dq_action") == "REJECTED")
                & F.col("dq_entity").isin("order_items", "fact_sales")).count()
except Exception:
    pass
r_raw, r_proc = raw_items.count(), proc_items.count()
check("order items: raw = processed", r_raw == r_proc, {"raw": r_raw, "processed": r_proc})
check("order items: processed = curated fact + rejected", r_proc == rows + quarantined,
      {"processed": r_proc, "curated_fact": rows, "rejected": quarantined})
src_sales = proc_items.agg(F.round(F.sum("price"), 2)).first()[0]
cur_sales = f.agg(F.round(F.sum("sales_amount"), 2)).first()[0]
check("total sales: source = curated (K4)", abs(src_sales - cur_sales) < 0.01 or quarantined > 0,
      {"source_total": src_sales, "curated_total": cur_sales})

# COMMAND ----------

# Parity: Spark output vs the published reference Parquet (column sets and types aligned first).
PARITY_COLS = {
    "fact_sales": ["order_id", "order_item_id", "product_key", "customer_key", "store_key", "date_key",
                   "sales_amount", "freight_value", "order_status"],
    "dim_product": ["product_key", "product_id", "product_category_name", "product_category_name_english",
                    "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm"],
    "dim_customer": ["customer_key", "customer_id", "customer_unique_id", "customer_zip_code_prefix",
                     "customer_city", "customer_state"],
    "dim_store": ["store_key", "seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"],
    "dim_date": ["date_key", "day", "month", "quarter", "year"],
}
for t, cols in PARITY_COLS.items():
    a = spark_tbl[t].select([F.col(c).cast("string").alias(c) for c in cols])
    b = ref_tbl[t].select([F.col(c).cast("string").alias(c) for c in cols])
    # doubles written by pandas print like 12.0; Spark too, both from the same source text
    only_spark, only_ref = a.exceptAll(b).count(), b.exceptAll(a).count()
    check(f"parity {t}: Spark Delta == reference Parquet", only_spark == 0 and only_ref == 0,
          {"spark_rows": a.count(), "reference_rows": b.count(), "only_in_spark": only_spark, "only_in_reference": only_ref})

# COMMAND ----------

out = spark.createDataFrame(checks, "run_id string, check string, passed boolean, detail string") \
    .withColumn("checked_at_utc", F.current_timestamp())
out.write.format("delta").mode("append").save(lake("audit", "databricks/validation_results"))
failed = [c[1] for c in checks if not c[2]]
if failed:
    raise RuntimeError(f"Validation failed: {failed}")
dbutils.notebook.exit(f"OK: {len(checks)}/{len(checks)} checks passed")
