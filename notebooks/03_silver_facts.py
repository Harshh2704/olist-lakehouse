# Databricks notebook source
from pyspark.sql import functions as F, Window

def bronze(name):
    df = spark.table(f"workspace.bronze.{name}")
    return df.toDF(*[c.replace("\ufeff", "") for c in df.columns])

def save(df, name):
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(f"workspace.silver.{name}"))
    return spark.table(f"workspace.silver.{name}").count()

report = []

# orders
b = bronze("orders")
s = (b.select(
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
report.append(("orders", b.count(), save(s, "orders")))

# order_items
b = bronze("order_items")
s = (b.select(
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
report.append(("order_items", b.count(), save(s, "order_items")))

# order_payments
b = bronze("order_payments")
s = (b.select(
        F.trim("order_id").alias("order_id"),
        F.col("payment_sequential").try_cast("int").alias("payment_sequential"),
        F.lower(F.trim("payment_type")).alias("payment_type"),
        F.col("payment_installments").try_cast("int").alias("payment_installments"),
        F.col("payment_value").try_cast("decimal(10,2)").alias("payment_value"))
     .filter(F.col("order_id").isNotNull() & F.col("payment_sequential").isNotNull()
             & (F.col("payment_value") >= 0))
     .dropDuplicates(["order_id", "payment_sequential"]))
report.append(("order_payments", b.count(), save(s, "order_payments")))

# order_reviews
b = bronze("order_reviews")
w = Window.partitionBy("review_id", "order_id").orderBy(F.col("answer_ts").desc_nulls_last())
s = (b.select(
        F.trim("review_id").alias("review_id"),
        F.trim("order_id").alias("order_id"),
        F.col("review_score").try_cast("int").alias("review_score"),
        F.trim("review_comment_title").alias("comment_title"),
        F.trim("review_comment_message").alias("comment_message"),
        F.col("review_creation_date").try_cast("timestamp").alias("created_ts"),
        F.col("review_answer_timestamp").try_cast("timestamp").alias("answer_ts"))
     .filter(F.col("review_id").isNotNull() & F.col("order_id").isNotNull()
             & F.col("review_score").between(1, 5))
     .withColumn("_rn", F.row_number().over(w))
     .filter(F.col("_rn") == 1).drop("_rn"))
report.append(("order_reviews", b.count(), save(s, "order_reviews")))

print(f"{'table':16} {'bronze':>10} {'silver':>10}")
for name, n_in, n_out in report:
    print(f"{name:16} {n_in:>10} {n_out:>10}")

# referential checks (all should be 0)
t = lambda n: spark.table(f"workspace.silver.{n}")
checks = {
    "orders without customer":  t("orders").join(t("customers"), "customer_id", "left_anti").count(),
    "items without order":      t("order_items").join(t("orders"), "order_id", "left_anti").count(),
    "items without product":    t("order_items").join(t("products"), "product_id", "left_anti").count(),
    "items without seller":     t("order_items").join(t("sellers"), "seller_id", "left_anti").count(),
    "payments without order":   t("order_payments").join(t("orders"), "order_id", "left_anti").count(),
    "reviews without order":    t("order_reviews").join(t("orders"), "order_id", "left_anti").count(),
}
print()
for k, v in checks.items():
    print(f"{k:28} {v:>8}  {'OK' if v == 0 else 'CHECK'}")

# COMMAND ----------

