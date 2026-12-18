# Databricks notebook source
from pyspark.sql import functions as F

base = "/Volumes/workspace/bronze/raw_files/batches/"
TABLES = ["orders", "order_items"]

# reset (makes the notebook re-runnable)
for n in TABLES:
    spark.sql(f"DROP TABLE IF EXISTS workspace.bronze.{n}_inc")
    spark.sql(f"DROP TABLE IF EXISTS workspace.silver.{n}_inc")
spark.sql("DROP TABLE IF EXISTS workspace.silver.pipeline_run_log")

# ---------- Silver cleaning (same rules as 03_silver_facts) ----------
def clean_orders(b):
    return (b.select(
            F.trim("order_id").alias("order_id"),
            F.trim("customer_id").alias("customer_id"),
            F.lower(F.trim("order_status")).alias("order_status"),
            F.col("order_purchase_timestamp").try_cast("timestamp").alias("purchase_ts"),
            F.col("order_approved_at").try_cast("timestamp").alias("approved_ts"),
            F.col("order_delivered_carrier_date").try_cast("timestamp").alias("carrier_ts"),
            F.col("order_delivered_customer_date").try_cast("timestamp").alias("delivered_ts"),
            F.col("order_estimated_delivery_date").try_cast("timestamp").alias("estimated_delivery_ts"))
        .filter(F.col("order_id").isNotNull() & F.col("customer_id").isNotNull()
                & F.col("purchase_ts").isNotNull())
        .dropDuplicates(["order_id"]))

def clean_items(b):
    return (b.select(
            F.trim("order_id").alias("order_id"),
            F.col("order_item_id").try_cast("int").alias("order_item_id"),
            F.trim("product_id").alias("product_id"),
            F.trim("seller_id").alias("seller_id"),
            F.col("shipping_limit_date").try_cast("timestamp").alias("shipping_limit_ts"),
            F.col("price").try_cast("decimal(10,2)").alias("price"),
            F.col("freight_value").try_cast("decimal(10,2)").alias("freight_value"))
        .filter(F.col("order_id").isNotNull() & F.col("order_item_id").isNotNull()
                & F.col("product_id").isNotNull() & F.col("seller_id").isNotNull()
                & (F.col("price") >= 0) & (F.col("freight_value") >= 0))
        .dropDuplicates(["order_id", "order_item_id"]))

CONFIG = {
    "orders":      {"clean": clean_orders, "keys": ["order_id"]},
    "order_items": {"clean": clean_items,  "keys": ["order_id", "order_item_id"]},
}

# ---------- MERGE (upsert) ----------
def merge_into(src_df, target, keys):
    if not spark.catalog.tableExists(target):
        src_df.limit(0).write.format("delta").saveAsTable(target)
    src_df.createOrReplaceTempView("src")
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    cols = [c for c in src_df.columns if c not in keys]
    changed = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in cols)
    spark.sql(f"""
        MERGE INTO {target} t USING src s ON {on}
        WHEN MATCHED AND ({changed}) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")
    m = spark.sql(f"DESCRIBE HISTORY {target} LIMIT 1").select("operationMetrics").first()[0]
    return int(m.get("numTargetRowsInserted", 0)), int(m.get("numTargetRowsUpdated", 0))

# ---------- run the 3 batches ----------
log = []
for n in (1, 2, 3):
    for name in TABLES:
        bronze_tbl = f"workspace.bronze.{name}_inc"
        silver_tbl = f"workspace.silver.{name}_inc"

        raw = (spark.read.option("header", True).csv(f"{base}batch_{n}/{name}")
               .withColumn("_batch_id", F.lit(n))
               .withColumn("_source_file", F.col("_metadata.file_path"))
               .withColumn("_ingested_at", F.current_timestamp()))
        raw.write.format("delta").mode("append").saveAsTable(bronze_tbl)

        batch_rows = spark.table(bronze_tbl).filter(F.col("_batch_id") == n)
        cleaned = CONFIG[name]["clean"](batch_rows)
        src_rows = cleaned.count()
        ins, upd = merge_into(cleaned, silver_tbl, CONFIG[name]["keys"])
        total = spark.table(silver_tbl).count()
        log.append((n, name, src_rows, ins, upd, src_rows - ins - upd, total))

log_df = (spark.createDataFrame(
            log, "batch_id int, table_name string, source_rows int, inserted int, updated int, unchanged_duplicates int, silver_total int")
          .withColumn("run_ts", F.current_timestamp()))
log_df.write.format("delta").mode("overwrite").saveAsTable("workspace.silver.pipeline_run_log")
spark.table("workspace.silver.pipeline_run_log").orderBy("table_name", "batch_id").drop("run_ts").show(truncate=False)

# ---------- reconciliation against the full-load Silver tables ----------
print(f"{'table':14} {'inc_rows':>9} {'full_rows':>10} {'diff_rows':>10}  status")
for name in TABLES:
    a = spark.table(f"workspace.silver.{name}_inc")
    b = spark.table(f"workspace.silver.{name}")
    diff = a.exceptAll(b).count() + b.exceptAll(a).count()
    ok = a.count() == b.count() and diff == 0
    print(f"{name:14} {a.count():>9} {b.count():>10} {diff:>10}  {'OK' if ok else 'CHECK'}")
print("bronze orders_inc rows (raw, includes replays):", spark.table("workspace.bronze.orders_inc").count())

# COMMAND ----------

