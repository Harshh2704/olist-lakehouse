# Databricks notebook source
from pyspark.sql import functions as F

t = lambda n: spark.table(f"workspace.silver.{n}")

def save(df, name):
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(f"workspace.gold.{name}"))
    return spark.table(f"workspace.gold.{name}").count()

# ---- fact_payments ----
o = t("orders").select("order_id", "customer_id", "order_status",
                       F.to_date("purchase_ts").alias("purchase_date"))
fact_payments = (t("order_payments").join(o, "order_id", "left")
    .select("order_id", "payment_sequential", "payment_type", "payment_installments",
            "payment_value", "customer_id", "order_status", "purchase_date"))
n_pay = save(fact_payments, "fact_payments")

# ---- dim_geography (one row per zip prefix, with Brazilian region) ----
regions = {
    "North":        ["AC", "AP", "AM", "PA", "RO", "RR", "TO"],
    "Northeast":    ["AL", "BA", "CE", "MA", "PB", "PE", "PI", "RN", "SE"],
    "Central-West": ["DF", "GO", "MT", "MS"],
    "Southeast":    ["ES", "MG", "RJ", "SP"],
    "South":        ["PR", "RS", "SC"],
}
region_expr = None
for name, states in regions.items():
    cond = F.col("state").isin(states)
    region_expr = F.when(cond, name) if region_expr is None else region_expr.when(cond, name)
region_expr = region_expr.otherwise("Unknown")

dim_geography = t("geolocation").withColumn("region", region_expr)
n_geo = save(dim_geography, "dim_geography")

# ---- verification ----
print("fact_payments rows:", n_pay)
print("dim_geography rows:", n_geo)
print("payments without order date:",
      spark.table("workspace.gold.fact_payments").filter("purchase_date IS NULL").count())
spark.sql("SELECT ROUND(SUM(payment_value), 2) AS total_payments FROM workspace.gold.fact_payments").show()
spark.sql("""SELECT region, COUNT(*) AS zip_prefixes
             FROM workspace.gold.dim_geography GROUP BY region ORDER BY 2 DESC""").show()
spark.sql("""SELECT payment_type, COUNT(*) AS payments, ROUND(SUM(payment_value), 2) AS value
             FROM workspace.gold.fact_payments GROUP BY 1 ORDER BY 3 DESC""").show()

# COMMAND ----------

