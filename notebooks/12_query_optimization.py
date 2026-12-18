# Databricks notebook source
import time

G = "workspace.gold"

heavy = f"""
SELECT p.category_en, ROUND(SUM(i.price), 2) AS revenue
FROM {G}.fact_order_items i
JOIN {G}.fact_orders o   ON i.order_id = o.order_id
JOIN {G}.dim_products p  ON i.product_id = p.product_id
WHERE o.order_status NOT IN ('canceled', 'unavailable')
GROUP BY p.category_en
"""
light = f"SELECT category_en, ROUND(revenue, 2) AS revenue FROM {G}.agg_category_performance"

def plan(q):
    return spark.sql("EXPLAIN FORMATTED " + q).first()[0]

def summary(q):
    keys = ("Join", "Exchange", "Scan", "Aggregate")
    return [l.strip() for l in plan(q).splitlines()
            if l.strip().startswith("(") and any(k in l for k in keys)]

def timed(q, runs=3):
    out = []
    for _ in range(runs):
        t0 = time.perf_counter()
        spark.sql(q).collect()
        out.append(round(time.perf_counter() - t0, 2))
    return out

print("=== HEAVY query: plan nodes ===")
for l in summary(heavy): print(l)
print("\n=== LIGHT query (agg table): plan nodes ===")
for l in summary(light): print(l)

print("\nruntime in seconds, 3 runs each")
print("heavy (3-table join):", timed(heavy))
print("light (agg table)   :", timed(light))

# same answer from both?
a = spark.sql(heavy).selectExpr("category_en", "CAST(revenue AS DOUBLE) AS revenue")
b = spark.sql(light).selectExpr("category_en", "CAST(revenue AS DOUBLE) AS revenue")
print("\nrows differing between the two results:", a.exceptAll(b).count() + b.exceptAll(a).count())

spark.sql(f"DESCRIBE DETAIL {G}.fact_order_items").select("numFiles", "sizeInBytes").show()

print("\n=== FULL PLAN of the heavy query ===")
print(plan(heavy))

# COMMAND ----------

