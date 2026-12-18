# Databricks notebook source
g = "workspace.gold"
valid = "order_status NOT IN ('canceled', 'unavailable')"

spark.sql(f"""
CREATE OR REPLACE TABLE {g}.agg_monthly_sales AS
SELECT date_format(purchase_date, 'yyyy-MM')            AS year_month,
       COUNT(*)                                         AS orders,
       COUNT(DISTINCT customer_unique_id)               AS unique_customers,
       SUM(items_revenue)                               AS items_revenue,
       SUM(freight_total)                               AS freight_total,
       ROUND(SUM(items_revenue) / COUNT(*), 2)          AS avg_order_value,
       ROUND(AVG(review_score), 2)                      AS avg_review_score
FROM {g}.fact_orders
WHERE {valid}
GROUP BY 1
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {g}.agg_category_performance AS
SELECT p.category_en,
       COUNT(DISTINCT i.order_id)   AS orders,
       COUNT(*)                     AS items_sold,
       SUM(i.price)                 AS revenue,
       ROUND(AVG(i.price), 2)       AS avg_price,
       SUM(i.freight_value)         AS freight_total
FROM {g}.fact_order_items i
JOIN {g}.dim_products p ON i.product_id = p.product_id
WHERE i.{valid}
GROUP BY p.category_en
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {g}.agg_seller_performance AS
SELECT i.seller_id, s.city, s.state,
       COUNT(DISTINCT i.order_id)        AS orders,
       COUNT(*)                          AS items_sold,
       SUM(i.price)                      AS revenue,
       ROUND(AVG(o.review_score), 2)     AS avg_review_score
FROM {g}.fact_order_items i
JOIN {g}.fact_orders o ON i.order_id = o.order_id
LEFT JOIN {g}.dim_sellers s ON i.seller_id = s.seller_id
WHERE o.{valid}
GROUP BY i.seller_id, s.city, s.state
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {g}.agg_state_summary AS
SELECT customer_state,
       COUNT(DISTINCT customer_unique_id)                                   AS customers,
       COUNT(*)                                                             AS orders,
       SUM(items_revenue)                                                   AS items_revenue,
       ROUND(SUM(items_revenue) / COUNT(*), 2)                              AS avg_order_value,
       ROUND(AVG(CASE WHEN order_status = 'delivered' THEN delivery_days END), 1) AS avg_delivery_days,
       ROUND(100 * AVG(CASE WHEN order_status = 'delivered'
                            THEN CAST(is_late AS INT) END), 2)              AS late_delivery_pct,
       ROUND(AVG(review_score), 2)                                          AS avg_review_score
FROM {g}.fact_orders
WHERE {valid}
GROUP BY customer_state
""")

for n in ["agg_monthly_sales", "agg_category_performance", "agg_seller_performance", "agg_state_summary"]:
    print(f"{n:28} {spark.table(f'{g}.{n}').count():>6} rows")

spark.sql(f"SELECT category_en, orders, items_sold, revenue FROM {g}.agg_category_performance ORDER BY revenue DESC LIMIT 5").show(truncate=False)
spark.sql(f"SELECT * FROM {g}.agg_monthly_sales ORDER BY year_month").show(30)

# COMMAND ----------

