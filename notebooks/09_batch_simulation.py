# Databricks notebook source
from pyspark.sql import functions as F

src = "/Volumes/workspace/bronze/raw_files/olist/"
out = "/Volumes/workspace/bronze/raw_files/batches/"

def rd(f):
    return (spark.read.option("header", True).option("multiLine", True)
            .option("quote", '"').option("escape", '"').csv(src + f))

orders = rd("olist_orders_dataset.csv")
items = rd("olist_order_items_dataset.csv")

# batch 1: before 2017-10, batch 2: 2017-10 to 2018-03, batch 3: 2018-04 onward
ym = F.substring("order_purchase_timestamp", 1, 7)
batch_map = orders.select(
    "order_id",
    F.when(ym < "2017-10", 1).when(ym < "2018-04", 2).otherwise(3).alias("batch_id"))

# 1,000 batch-1 orders re-delivered in batch 3 (deterministic selection)
replay = (batch_map.filter("batch_id = 1")
          .orderBy(F.xxhash64("order_id")).limit(1000).select("order_id"))

for n in (1, 2, 3):
    ids = batch_map.filter(F.col("batch_id") == n).select("order_id")
    if n == 3:
        ids = ids.union(replay)
    for name, df in (("orders", orders), ("order_items", items)):
        (df.join(ids, "order_id", "left_semi")
           .coalesce(1).write.mode("overwrite")
           .option("header", True).csv(f"{out}batch_{n}/{name}"))

# verification
tot = {"orders": 0, "order_items": 0}
print(f"{'batch':8} {'orders':>10} {'order_items':>12}")
for n in (1, 2, 3):
    row = []
    for name in ("orders", "order_items"):
        c = spark.read.option("header", True).csv(f"{out}batch_{n}/{name}").count()
        tot[name] += c
        row.append(c)
    print(f"batch_{n:<2} {row[0]:>10} {row[1]:>12}")
print("total", tot)

all_orders = None
for n in (1, 2, 3):
    d = spark.read.option("header", True).csv(f"{out}batch_{n}/orders").select("order_id")
    all_orders = d if all_orders is None else all_orders.union(d)
print("distinct order_id across batches:", all_orders.distinct().count())

# COMMAND ----------

