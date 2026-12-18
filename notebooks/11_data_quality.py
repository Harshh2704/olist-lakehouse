# Databricks notebook source
from pyspark.sql import functions as F

B, S, G = "workspace.bronze", "workspace.silver", "workspace.gold"
results = []

def rule(layer, table, name, severity, failed_sql, total_sql=None):
    failed = spark.sql(failed_sql).first()[0] or 0
    total = spark.sql(total_sql or f"SELECT COUNT(*) FROM {table}").first()[0]
    status = "PASS" if failed == 0 else ("FAIL" if severity == "error" else "WARN")
    results.append((layer, table, name, severity, int(total), int(failed), status))

def unique(layer, table, keys):
    k = ", ".join(keys)
    rule(layer, table, f"unique({k})", "error",
         f"SELECT COUNT(*) FROM (SELECT {k} FROM {table} GROUP BY {k} HAVING COUNT(*) > 1) x")

def notnull(layer, table, col):
    rule(layer, table, f"{col} not null", "error", f"SELECT COUNT(*) FROM {table} WHERE {col} IS NULL")

def recon_count(layer, a, b, name):
    rule(layer, b, name, "error",
         f"SELECT ABS((SELECT COUNT(*) FROM {a}) - (SELECT COUNT(*) FROM {b}))",
         f"SELECT COUNT(*) FROM {b}")

def recon_sum(layer, a, ca, b, cb, name):
    rule(layer, b, name, "error",
         f"SELECT CASE WHEN (SELECT SUM({ca}) FROM {a}) = (SELECT SUM({cb}) FROM {b}) THEN 0 ELSE 1 END",
         "SELECT 1")

def ri(layer, child, col, parent, pcol):
    rule(layer, child, f"{col} exists in {parent.split('.')[-1]}.{pcol}", "error",
         f"SELECT COUNT(*) FROM {child} c LEFT ANTI JOIN {parent} p ON c.{col} = p.{pcol}")

# ---- uniqueness ----
unique("silver", f"{S}.customers", ["customer_id"])
unique("silver", f"{S}.sellers", ["seller_id"])
unique("silver", f"{S}.products", ["product_id"])
unique("silver", f"{S}.orders", ["order_id"])
unique("silver", f"{S}.order_items", ["order_id", "order_item_id"])
unique("silver", f"{S}.order_payments", ["order_id", "payment_sequential"])
unique("silver", f"{S}.order_reviews", ["review_id", "order_id"])
unique("gold", f"{G}.fact_orders", ["order_id"])
unique("gold", f"{G}.dim_customers", ["customer_id"])
unique("gold", f"{G}.dim_products", ["product_id"])
unique("gold", f"{G}.dim_sellers", ["seller_id"])
unique("gold", f"{G}.dim_date", ["date"])
unique("gold", f"{G}.dim_geography", ["zip_code_prefix"])

# ---- not null ----
notnull("silver", f"{S}.orders", "purchase_ts")
notnull("silver", f"{S}.orders", "customer_id")
notnull("silver", f"{S}.order_items", "price")
notnull("silver", f"{S}.order_payments", "payment_value")
notnull("silver", f"{S}.order_reviews", "review_score")

# ---- valid values ----
rule("silver", f"{S}.orders", "order_status in known set", "error",
     f"""SELECT COUNT(*) FROM {S}.orders WHERE order_status NOT IN
         ('delivered','shipped','canceled','unavailable','invoiced','processing','created','approved')""")
rule("silver", f"{S}.order_reviews", "review_score between 1 and 5", "error",
     f"SELECT COUNT(*) FROM {S}.order_reviews WHERE review_score NOT BETWEEN 1 AND 5")
rule("silver", f"{S}.order_items", "price > 0", "error", f"SELECT COUNT(*) FROM {S}.order_items WHERE price <= 0")
rule("silver", f"{S}.order_items", "freight_value >= 0", "error", f"SELECT COUNT(*) FROM {S}.order_items WHERE freight_value < 0")
rule("silver", f"{S}.order_payments", "payment_value >= 0", "error", f"SELECT COUNT(*) FROM {S}.order_payments WHERE payment_value < 0")
rule("silver", f"{S}.order_payments", "payment_type in known set", "error",
     f"""SELECT COUNT(*) FROM {S}.order_payments WHERE payment_type NOT IN
         ('credit_card','boleto','voucher','debit_card','not_defined')""")
rule("silver", f"{S}.order_payments", "payment_installments >= 1", "warn",
     f"SELECT COUNT(*) FROM {S}.order_payments WHERE payment_installments < 1")

# ---- business logic ----
rule("silver", f"{S}.orders", "delivered_ts not before purchase_ts", "error",
     f"SELECT COUNT(*) FROM {S}.orders WHERE delivered_ts < purchase_ts")
rule("silver", f"{S}.orders", "delivered_ts not before carrier_ts", "warn",
     f"SELECT COUNT(*) FROM {S}.orders WHERE delivered_ts < carrier_ts")
rule("silver", f"{S}.orders", "delivered orders have delivered_ts", "warn",
     f"SELECT COUNT(*) FROM {S}.orders WHERE order_status = 'delivered' AND delivered_ts IS NULL")

# ---- reconciliation: bronze -> silver (row counts) ----
for t in ["customers", "sellers", "products", "orders", "order_items", "order_payments", "order_reviews"]:
    recon_count("bronze_vs_silver", f"{B}.{t}", f"{S}.{t}", f"row count matches bronze.{t}")

# ---- reconciliation: silver -> gold ----
recon_count("silver_vs_gold", f"{S}.orders", f"{G}.fact_orders", "row count matches silver.orders")
recon_count("silver_vs_gold", f"{S}.order_items", f"{G}.fact_order_items", "row count matches silver.order_items")
recon_count("silver_vs_gold", f"{S}.order_payments", f"{G}.fact_payments", "row count matches silver.order_payments")
recon_sum("silver_vs_gold", f"{S}.order_items", "price", f"{G}.fact_order_items", "price", "sum(price) matches silver")
recon_sum("silver_vs_gold", f"{S}.order_items", "freight_value", f"{G}.fact_order_items", "freight_value", "sum(freight_value) matches silver")
recon_sum("silver_vs_gold", f"{S}.order_payments", "payment_value", f"{G}.fact_payments", "payment_value", "sum(payment_value) matches silver")

# ---- referential integrity (gold star schema) ----
ri("gold", f"{G}.fact_orders", "customer_id", f"{G}.dim_customers", "customer_id")
ri("gold", f"{G}.fact_orders", "purchase_date", f"{G}.dim_date", "date")
ri("gold", f"{G}.fact_order_items", "order_id", f"{G}.fact_orders", "order_id")
ri("gold", f"{G}.fact_order_items", "product_id", f"{G}.dim_products", "product_id")
ri("gold", f"{G}.fact_order_items", "seller_id", f"{G}.dim_sellers", "seller_id")
ri("gold", f"{G}.fact_payments", "order_id", f"{G}.fact_orders", "order_id")

# ---- save results ----
df = (spark.createDataFrame(
        results, "layer string, table_name string, rule string, severity string, total_rows long, failed_rows long, status string")
      .withColumn("run_ts", F.current_timestamp()))
df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{G}.dq_results")

res = spark.table(f"{G}.dq_results")
res.groupBy("status").count().show()
res.filter("status <> 'PASS'").select("layer", "table_name", "rule", "total_rows", "failed_rows", "status").show(truncate=False)

n_fail = res.filter("status = 'FAIL'").count()
print("Rules checked:", res.count(), "| Pipeline gate:", "FAILED" if n_fail else "PASSED")
if n_fail:
    raise Exception(f"{n_fail} data quality rule(s) failed")

# COMMAND ----------

