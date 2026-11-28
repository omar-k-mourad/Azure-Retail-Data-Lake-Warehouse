# Synapse Spark notebook source: NB_03_QualityAndReconciliation
# Executes entity-level and curated DQ checks, quarantines rejects, then publishes only if critical checks pass.
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from functools import reduce
import json

# Synapse notebook parameter cell (pipeline overrides these values).
storageAccount = "<storage-account>"
container = "retail"
runId = "manual_run"
sa=storageAccount; cont=container; run_id=runId
base=f"abfss://{cont}@{sa}.dfs.core.windows.net"
stage=f"{base}/curated/_staging/{run_id}"
final=f"{base}/curated"
results=[]
quarantine=[]
critical_failures=0
failed_rule_count=0

def record(entity, rule_id, rule_name, severity, input_df, bad_df):
    global critical_failures, failed_rule_count
    total=input_df.count(); bad_count=bad_df.count()
    status="PASS" if bad_count == 0 else "FAIL"
    results.append((run_id,entity,rule_id,rule_name,severity,status,int(total),int(bad_count),int(total-bad_count)))
    if bad_count:
        failed_rule_count += 1
        tagged=(bad_df.withColumn("dq_run_id",F.lit(run_id))
                .withColumn("dq_rule_id",F.lit(rule_id))
                .withColumn("dq_failure_reason",F.lit(rule_name))
                .withColumn("dq_severity",F.lit(severity)))
        quarantine.append(tagged)
        if severity == "CRITICAL": critical_failures += 1
    return bad_count

def evaluate_mask(df, entity, rule_id, name, valid_expr, severity="CRITICAL"):
    bad=df.where(~F.coalesce(valid_expr,F.lit(False)))
    return record(entity,rule_id,name,severity,df,bad)

def fk_check(child, child_col, parent, parent_col, entity, rule_id, name, severity="CRITICAL"):
    parent_keys=parent.select(F.col(parent_col).alias("_parent_key")).where(F.col("_parent_key").isNotNull()).distinct()
    bad=child.join(parent_keys, child[child_col] == parent_keys["_parent_key"], "left_anti")
    return record(entity,rule_id,name,severity,child,bad)

def unique_check(df, entity, rule_id, name, cols, severity="CRITICAL"):
    w=Window.partitionBy(*cols).orderBy(*[F.col(c).asc_nulls_last() for c in cols])
    bad=df.withColumn("_dq_rn",F.row_number().over(w)).where(F.col("_dq_rn")>1).drop("_dq_rn")
    return record(entity,rule_id,name,severity,df,bad)

# Read processed source entities.
customers=spark.read.parquet(f"{base}/processed/customers/")
orders=spark.read.parquet(f"{base}/processed/orders/")
items=spark.read.parquet(f"{base}/processed/order_items/")
payments=spark.read.parquet(f"{base}/processed/payments/")
reviews=spark.read.parquet(f"{base}/processed/reviews/")
products=spark.read.parquet(f"{base}/processed/products/")
sellers=spark.read.parquet(f"{base}/processed/sellers/")

# Source/entity checks: 15 explicit rules (>=10 project requirement).
evaluate_mask(items,"order_items","DQ01","Order ID is not null",F.col("order_id").isNotNull() & (F.trim(F.col("order_id"))!=""))
evaluate_mask(items,"order_items","DQ02","Order item ID is not null",F.col("order_item_id").isNotNull())
unique_check(items,"order_items","DQ03","Order item business key is unique",["order_id","order_item_id"])
evaluate_mask(items,"order_items","DQ04","Price is numeric and non-negative",F.col("price").isNotNull() & (F.col("price")>=0),"HIGH")
evaluate_mask(items,"order_items","DQ05","Freight is numeric and non-negative",F.col("freight_value").isNotNull() & (F.col("freight_value")>=0),"HIGH")
evaluate_mask(orders,"orders","DQ06","Order ID is not null",F.col("order_id").isNotNull() & (F.trim(F.col("order_id"))!=""))
unique_check(orders,"orders","DQ07","Order ID is unique",["order_id"])
evaluate_mask(reviews,"reviews","DQ08","Review score is between 1 and 5",F.col("review_score").between(1,5),"HIGH")
evaluate_mask(products,"products","DQ09","Product ID is not null",F.col("product_id").isNotNull())
evaluate_mask(customers,"customers","DQ10","Customer ID is not null",F.col("customer_id").isNotNull())
evaluate_mask(sellers,"sellers","DQ11","Seller ID is not null",F.col("seller_id").isNotNull())
evaluate_mask(payments,"payments","DQ12","Payment value is numeric and non-negative",F.col("payment_value").isNotNull() & (F.col("payment_value")>=0),"HIGH")
fk_check(items,"product_id",products,"product_id","order_items","DQ13","Product reference exists")
fk_check(items,"seller_id",sellers,"seller_id","order_items","DQ14","Seller reference exists")
fk_check(orders,"customer_id",customers,"customer_id","orders","DQ15","Customer reference exists")
fk_check(items,"order_id",orders,"order_id","order_items","DQ17","Order reference exists")
fk_check(payments,"order_id",orders,"order_id","payments","DQ18","Payment order reference exists")
fk_check(reviews,"order_id",orders,"order_id","reviews","DQ19","Review order reference exists","HIGH")
# Purchase timestamp required for fact date; lifecycle delivery dates remain optional.
evaluate_mask(orders,"orders","DQ20","Purchase timestamp is valid",F.col("order_purchase_timestamp").isNotNull())
# Delivery date cannot precede purchase date when both values exist.
evaluate_mask(orders,"orders","DQ21","Delivered timestamp is not before purchase",F.col("order_delivered_customer_date").isNull() | (F.col("order_delivered_customer_date")>=F.col("order_purchase_timestamp")),"HIGH")

# Curated checks against the staged output.
fact=spark.read.parquet(f"{stage}/fact_sales/")
dims={n:spark.read.parquet(f"{stage}/{n}/") for n in ["dim_product","dim_customer","dim_store","dim_date"]}
unique_check(fact,"fact_sales","DQ22","Fact grain is unique",["order_id","order_item_id"])
for col,dim,key,rule in [("product_key","dim_product","product_key","DQ23"),("customer_key","dim_customer","customer_key","DQ24"),("store_key","dim_store","store_key","DQ25"),("date_key","dim_date","date_key","DQ26")]:
    fact_keys=fact.select(F.col(col).alias("_fact_key"))
    dimension_keys=dims[dim].select(F.col(key).alias("_dimension_key")).distinct()
    bad_keys=fact_keys.join(dimension_keys, F.col("_fact_key")==F.col("_dimension_key"), "left_anti")
    record("fact_sales",rule,f"{col} resolves to {dim}","CRITICAL",fact_keys,bad_keys)
source_count=items.count(); fact_count=fact.count()
recon_df=spark.createDataFrame([(int(source_count),int(fact_count))],["source_rows","fact_rows"])
recon_bad=recon_df.where(F.col("source_rows") != F.col("fact_rows"))
record("fact_sales","DQ27","Source to fact row-count reconciliation","CRITICAL",recon_df,recon_bad)

# Financial diagnostic: aggregate item+freight and payment at order grain; variance is diagnostic, not automatic rejection.
item_totals=items.groupBy("order_id").agg(F.sum(F.col("price")+F.col("freight_value")).alias("items_plus_freight"))
payment_totals=payments.groupBy("order_id").agg(F.sum("payment_value").alias("payment_total"))
financial=(item_totals.join(payment_totals,"order_id","full")
           .withColumn("items_plus_freight",F.coalesce(F.col("items_plus_freight"),F.lit(0.0)))
           .withColumn("payment_total",F.coalesce(F.col("payment_total"),F.lit(0.0)))
           .withColumn("variance",F.col("payment_total")-F.col("items_plus_freight")))
financial.write.mode("overwrite").parquet(f"{base}/audit/financial_reconciliation/run_id={run_id}/")

# Save DQ report and quarantine before deciding whether to publish.
cols=["run_id","entity","rule_id","rule_name","severity","status","input_rows","failed_rows","passed_rows"]
dq=spark.createDataFrame(results,cols)
dq.write.mode("overwrite").option("header",True).csv(f"{base}/audit/quality_results/run_id={run_id}/")
if quarantine:
    reject_df=reduce(lambda a,b:a.unionByName(b,allowMissingColumns=True),quarantine)
    reject_df.write.mode("overwrite").option("header",True).csv(f"{base}/quarantine/run_id={run_id}/")

if failed_rule_count:
    manifest={"run_id":run_id,"status":"FAILED_QUALITY","curated_published":False,"source_order_item_rows":source_count,"fact_sales_rows":fact_count,"failed_rules":int(failed_rule_count),"critical_failed_rules":int(critical_failures),"publication_policy":"fail closed on any DQ failure until team-approved thresholds exist"}
    spark.createDataFrame([(json.dumps(manifest),)], ["manifest_json"]).write.mode("overwrite").text(f"{base}/audit/run_manifest/run_id={run_id}/")
    raise RuntimeError(f"Data quality failures={failed_rule_count} (critical={critical_failures}); curated publication blocked")

# Publish only after all critical rules pass. Pipeline concurrency must be set to one.
for name in ["dim_customer","dim_product","dim_store","dim_date","fact_sales"]:
    target=f"{final}/{name}"
    if mssparkutils.fs.exists(target): mssparkutils.fs.rm(target, True)
    mssparkutils.fs.mv(f"{stage}/{name}",target,True)
manifest={"run_id":run_id,"status":"SUCCESS","curated_published":True,"source_order_item_rows":source_count,"fact_sales_rows":fact_count,"failed_rules":0,"critical_failed_rules":0}
spark.createDataFrame([(json.dumps(manifest),)], ["manifest_json"]).write.mode("overwrite").text(f"{base}/audit/run_manifest/run_id={run_id}/")
print(manifest)
