# Databricks notebook source
from pyspark.sql import functions as F

def bronze(name):
    df = spark.table(f"workspace.bronze.{name}")
    return df.toDF(*[c.replace("\ufeff", "") for c in df.columns])

def save(df, name):
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(f"workspace.silver.{name}"))
    return spark.table(f"workspace.silver.{name}").count()

report = []

# customers
b = bronze("customers")
s = (b.select(
        F.trim("customer_id").alias("customer_id"),
        F.trim("customer_unique_id").alias("customer_unique_id"),
        F.lpad(F.trim("customer_zip_code_prefix"), 5, "0").alias("zip_code_prefix"),
        F.initcap(F.trim("customer_city")).alias("city"),
        F.upper(F.trim("customer_state")).alias("state"))
     .filter(F.col("customer_id").isNotNull())
     .dropDuplicates(["customer_id"]))
report.append(("customers", b.count(), save(s, "customers")))

# sellers
b = bronze("sellers")
s = (b.select(
        F.trim("seller_id").alias("seller_id"),
        F.lpad(F.trim("seller_zip_code_prefix"), 5, "0").alias("zip_code_prefix"),
        F.initcap(F.trim("seller_city")).alias("city"),
        F.upper(F.trim("seller_state")).alias("state"))
     .filter(F.col("seller_id").isNotNull())
     .dropDuplicates(["seller_id"]))
report.append(("sellers", b.count(), save(s, "sellers")))

# geolocation: one row per zip prefix, Brazil bounds only
b = bronze("geolocation")
s = (b.select(
        F.lpad(F.trim("geolocation_zip_code_prefix"), 5, "0").alias("zip_code_prefix"),
        F.col("geolocation_lat").try_cast("double").alias("lat"),
        F.col("geolocation_lng").try_cast("double").alias("lng"),
        F.initcap(F.trim("geolocation_city")).alias("city"),
        F.upper(F.trim("geolocation_state")).alias("state"))
     .filter(F.col("zip_code_prefix").isNotNull()
             & F.col("lat").between(-34, 6) & F.col("lng").between(-74, -34))
     .groupBy("zip_code_prefix")
     .agg(F.avg("lat").alias("lat"), F.avg("lng").alias("lng"),
          F.min("city").alias("city"), F.min("state").alias("state")))
report.append(("geolocation", b.count(), save(s, "geolocation")))

# products (+ English category name)
b = bronze("products")
t = bronze("category_translation").select(
        F.trim("product_category_name").alias("category_pt"),
        F.trim("product_category_name_english").alias("category_en"))
s = (b.select(
        F.trim("product_id").alias("product_id"),
        F.trim("product_category_name").alias("category_pt"),
        F.col("product_name_lenght").try_cast("int").alias("name_length"),
        F.col("product_description_lenght").try_cast("int").alias("description_length"),
        F.col("product_photos_qty").try_cast("int").alias("photos_qty"),
        F.col("product_weight_g").try_cast("double").alias("weight_g"),
        F.col("product_length_cm").try_cast("double").alias("length_cm"),
        F.col("product_height_cm").try_cast("double").alias("height_cm"),
        F.col("product_width_cm").try_cast("double").alias("width_cm"))
     .filter(F.col("product_id").isNotNull())
     .dropDuplicates(["product_id"])
     .join(t, "category_pt", "left")
     .withColumn("category_en", F.coalesce("category_en", "category_pt", F.lit("unknown"))))
report.append(("products", b.count(), save(s, "products")))

print(f"{'table':14} {'bronze':>10} {'silver':>10}")
for name, n_in, n_out in report:
    print(f"{name:14} {n_in:>10} {n_out:>10}")

# COMMAND ----------

