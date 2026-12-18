# Databricks notebook source
from pyspark.sql import functions as F

base = "/Volumes/workspace/bronze/raw_files/olist/"

sources = {
    "customers":        "olist_customers_dataset.csv",
    "geolocation":      "olist_geolocation_dataset.csv",
    "order_items":      "olist_order_items_dataset.csv",
    "order_payments":   "olist_order_payments_dataset.csv",
    "order_reviews":    "olist_order_reviews_dataset.csv",
    "orders":           "olist_orders_dataset.csv",
    "products":         "olist_products_dataset.csv",
    "sellers":          "olist_sellers_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}

expected = {
    "customers": 99441, "geolocation": 1000163, "order_items": 112650,
    "order_payments": 103886, "order_reviews": 99224, "orders": 99441,
    "products": 32951, "sellers": 3095, "category_translation": 71,
}

for name, file in sources.items():
    df = (spark.read
          .option("header", True)
          .option("multiLine", True)
          .option("quote", '"')
          .option("escape", '"')
          .csv(base + file))
    df = (df.withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_ingested_at", F.current_timestamp()))
    (df.write.format("delta")
       .mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(f"workspace.bronze.{name}"))

print(f"{'table':22} {'rows':>10} {'expected':>10}  status")
for name in sources:
    n = spark.table(f"workspace.bronze.{name}").count()
    print(f"{name:22} {n:>10} {expected[name]:>10}  {'OK' if n == expected[name] else 'CHECK'}")

# COMMAND ----------

