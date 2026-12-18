# Databricks notebook source
from pyspark.sql import functions as F

t = lambda n: spark.table(f"workspace.silver.{n}")

def save(df, name):
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(f"workspace.gold.{name}"))
    return spark.table(f"workspace.gold.{name}").count()

report = []
geo = t("geolocation").select("zip_code_prefix", "lat", "lng")

# ---- dimensions ----
dim_customers = (t("customers").join(geo, "zip_code_prefix", "left")
    .select("customer_id", "customer_unique_id", "city", "state", "zip_code_prefix", "lat", "lng"))
report.append(("dim_customers", save(dim_customers, "dim_customers")))

dim_sellers = (t("sellers").join(geo, "zip_code_prefix", "left")
    .select("seller_id", "city", "state", "zip_code_prefix", "lat", "lng"))
report.append(("dim_sellers", save(dim_sellers, "dim_sellers")))

dim_products = t("products")
report.append(("dim_products", save(dim_products, "dim_products")))

r = t("orders").agg(F.min(F.to_date("purchase_ts")).alias("mn"),
                    F.max(F.to_date("estimated_delivery_ts")).alias("mx")).first()
dates = spark.sql(f"SELECT explode(sequence(DATE'{r.mn}', DATE'{r.mx}', INTERVAL 1 DAY)) AS date")
dim_date = dates.select(
    F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
    "date",
    F.year("date").alias("year"),
    F.quarter("date").alias("quarter"),
    F.month("date").alias("month"),
    F.date_format("date", "MMM").alias("month_name"),
    F.date_format("date", "yyyy-MM").alias("year_month"),
    F.dayofmonth("date").alias("day"),
    F.date_format("date", "E").alias("day_name"),
    F.dayofweek("date").alias("day_of_week"),
    F.dayofweek("date").isin(1, 7).alias("is_weekend"))
report.append(("dim_date", save(dim_date, "dim_date")))

# ---- fact_order_items ----
o = t("orders")
fact_order_items = (t("order_items")
    .join(o.select("order_id", "customer_id", "order_status",
                   F.to_date("purchase_ts").alias("purchase_date")), "order_id", "left")
    .select("order_id", "order_item_id", "product_id", "seller_id", "customer_id",
            "order_status", "purchase_date", "price", "freight_value",
            (F.col("price") + F.col("freight_value")).alias("item_total")))
report.append(("fact_order_items", save(fact_order_items, "fact_order_items")))

# ---- fact_orders ----
items = t("order_items").groupBy("order_id").agg(
    F.count("*").alias("items_count"),
    F.sum("price").alias("items_revenue"),
    F.sum("freight_value").alias("freight_total"))
pay = t("order_payments").groupBy("order_id").agg(
    F.sum("payment_value").alias("payment_total"),
    F.max("payment_installments").alias("max_installments"))
pay1 = (t("order_payments").filter(F.col("payment_sequential") == 1)
        .select("order_id", F.col("payment_type").alias("primary_payment_type")))
rev = t("order_reviews").groupBy("order_id").agg(
    F.round(F.avg("review_score"), 2).alias("review_score"))
cust = t("customers").select("customer_id", "customer_unique_id",
                             F.col("city").alias("customer_city"),
                             F.col("state").alias("customer_state"))
zero = F.lit(0).cast("decimal(12,2)")

fact_orders = (o.join(cust, "customer_id", "left")
    .join(items, "order_id", "left").join(pay, "order_id", "left")
    .join(pay1, "order_id", "left").join(rev, "order_id", "left")
    .select(
        "order_id", "customer_id", "customer_unique_id", "customer_city", "customer_state",
        "order_status", F.to_date("purchase_ts").alias("purchase_date"),
        "purchase_ts", "delivered_ts", "estimated_delivery_ts",
        F.coalesce("items_count", F.lit(0)).alias("items_count"),
        F.coalesce("items_revenue", zero).alias("items_revenue"),
        F.coalesce("freight_total", zero).alias("freight_total"),
        F.coalesce("payment_total", zero).alias("payment_total"),
        "max_installments", "primary_payment_type", "review_score",
        F.datediff("delivered_ts", "purchase_ts").alias("delivery_days"),
        F.datediff(F.to_date("delivered_ts"), F.to_date("estimated_delivery_ts")).alias("delivery_delay_days"))
    .withColumn("is_late", F.when(F.col("delivery_delay_days").isNotNull(),
                                  F.col("delivery_delay_days") > 0)))
report.append(("fact_orders", save(fact_orders, "fact_orders")))

# ---- verification ----
print(f"{'gold table':20} {'rows':>10}")
for name, n in report:
    print(f"{name:20} {n:>10}")

spark.sql("SELECT ROUND(SUM(price),2) AS items_revenue, ROUND(SUM(freight_value),2) AS freight FROM workspace.gold.fact_order_items").show()
spark.sql("SELECT ROUND(SUM(payment_total),2) AS payments FROM workspace.gold.fact_orders").show()
spark.sql("SELECT order_status, COUNT(*) AS orders FROM workspace.gold.fact_orders GROUP BY 1 ORDER BY 2 DESC").show()

# COMMAND ----------

