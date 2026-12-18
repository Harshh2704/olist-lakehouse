# Databricks notebook source
from pyspark.sql import functions as F

t = "workspace.silver.demo_orders_history"
spark.sql(f"CREATE OR REPLACE TABLE {t} AS SELECT * FROM workspace.silver.orders")
cnt = lambda q="": spark.sql(f"SELECT COUNT(*) AS n FROM {t} {q}").first().n

print("v0 rows:", cnt())

# change the table, then look at history and time travel
spark.sql(f"DELETE FROM {t} WHERE order_status = 'created'")
print("after DELETE:", cnt())
print("time travel, VERSION AS OF 0:", cnt("VERSION AS OF 0"))

spark.sql(f"RESTORE TABLE {t} TO VERSION AS OF 0")
print("after RESTORE:", cnt())

# schema enforcement: an extra column must be rejected
bad = spark.table("workspace.silver.orders").limit(5).withColumn("extra_col", F.lit("x"))
try:
    bad.write.format("delta").mode("append").saveAsTable(t)
    print("ERROR: write should have been blocked")
except Exception as e:
    print("Schema enforcement blocked the write:", type(e).__name__)

# schema evolution: allow the new column explicitly
bad.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(t)
print("after evolution append:", cnt(), "| columns:", len(spark.table(t).columns))

spark.sql(f"DESCRIBE HISTORY {t}").select("version", "timestamp", "operation").show(truncate=False)
spark.sql(f"DESCRIBE DETAIL {t}").select("format", "numFiles", "sizeInBytes").show()

# COMMAND ----------

