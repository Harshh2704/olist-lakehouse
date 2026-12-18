# Databricks notebook source
gold = {
 "dim_customers": "One row per customer_id: city, state, zip prefix and lat/lng from dim_geography",
 "dim_sellers": "One row per seller_id: city, state, zip prefix and lat/lng",
 "dim_products": "One row per product_id: Portuguese and English category, dimensions and weight",
 "dim_date": "Calendar table from first purchase date to last estimated delivery date",
 "dim_geography": "One row per zip prefix: average lat/lng, city, state and Brazilian region",
 "fact_orders": "One row per order: status, timestamps, item and payment totals, review score, delivery days and delay, is_late flag",
 "fact_order_items": "One row per order item: product, seller, customer, price, freight and item total",
 "fact_payments": "One row per payment: type, installments, value and order status",
 "agg_monthly_sales": "Monthly orders, customers, revenue, freight, average order value and review score (excludes canceled and unavailable orders)",
 "agg_category_performance": "Orders, items sold, revenue, average price and freight per English product category",
 "agg_seller_performance": "Orders, items sold, revenue and average review score per seller",
 "agg_state_summary": "Customers, orders, revenue, delivery days, late delivery percent and review score per customer state",
 "dq_results": "Data quality rule results (47 rules, PASS, WARN or FAIL) from notebook 11_data_quality",
}
for t, c in gold.items():
    spark.sql(f"COMMENT ON TABLE workspace.gold.{t} IS '{c}'")

bronze_names = ["customers", "geolocation", "order_items", "order_payments", "order_reviews",
                "orders", "products", "sellers", "category_translation"]
for t in bronze_names:
    spark.sql(f"COMMENT ON TABLE workspace.bronze.{t} IS 'Raw Olist {t} CSV loaded as strings with source file and ingestion timestamp'")
spark.sql("COMMENT ON TABLE workspace.bronze.orders_inc IS 'Simulated incremental batches of orders appended raw with batch_id (includes 1000 replayed rows)'")
spark.sql("COMMENT ON TABLE workspace.bronze.order_items_inc IS 'Simulated incremental batches of order items appended raw with batch_id (includes replayed rows)'")

silver_names = ["customers", "sellers", "products", "geolocation", "orders",
                "order_items", "order_payments", "order_reviews"]
for t in silver_names:
    spark.sql(f"COMMENT ON TABLE workspace.silver.{t} IS 'Cleaned, typed and deduplicated {t}'")
spark.sql("COMMENT ON TABLE workspace.silver.orders_inc IS 'Orders built incrementally with Delta MERGE from 3 simulated batches; reconciles to silver.orders'")
spark.sql("COMMENT ON TABLE workspace.silver.order_items_inc IS 'Order items built incrementally with Delta MERGE from 3 simulated batches; reconciles to silver.order_items'")
spark.sql("COMMENT ON TABLE workspace.silver.pipeline_run_log IS 'Per-batch MERGE log: source rows, inserted, updated, unchanged duplicates'")
spark.sql("COMMENT ON TABLE workspace.silver.demo_orders_history IS 'Scratch table used to demonstrate Delta history, time travel, schema enforcement and evolution'")

# ---- data dictionary as markdown for the README ----
rows = spark.sql("""
    SELECT table_schema, table_name, comment
    FROM workspace.information_schema.tables
    WHERE table_schema IN ('bronze', 'silver', 'gold')
    ORDER BY CASE table_schema WHEN 'bronze' THEN 1 WHEN 'silver' THEN 2 ELSE 3 END, table_name
""").collect()

lines = ["| Layer | Table | Rows | Description |", "|---|---|---:|---|"]
for r in rows:
    n = spark.table(f"workspace.{r.table_schema}.{r.table_name}").count()
    lines.append(f"| {r.table_schema} | {r.table_name} | {n:,} | {r.comment or ''} |")
print("\n".join(lines))
print("\ntables documented:", len(rows))

# COMMAND ----------

