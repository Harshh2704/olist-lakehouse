# Databricks notebook source
queries = {
"1. Monthly revenue and month-over-month growth": """
SELECT year_month, items_revenue,
       ROUND(100 * (items_revenue - LAG(items_revenue) OVER (ORDER BY year_month))
             / LAG(items_revenue) OVER (ORDER BY year_month), 1) AS mom_growth_pct
FROM workspace.gold.agg_monthly_sales
WHERE year_month BETWEEN '2017-01' AND '2018-08'
ORDER BY year_month
""",
"2. Top 10 categories by revenue with share of total": """
SELECT category_en, revenue,
       ROUND(100 * revenue / SUM(revenue) OVER (), 2) AS revenue_share_pct
FROM workspace.gold.agg_category_performance
ORDER BY revenue DESC
LIMIT 10
""",
"3. Top 10 sellers by revenue (at least 30 orders)": """
SELECT seller_id, state, orders, revenue, avg_review_score
FROM workspace.gold.agg_seller_performance
WHERE orders >= 30
ORDER BY revenue DESC
LIMIT 10
""",
"4. States with the highest late-delivery rate (at least 100 orders)": """
SELECT customer_state, orders, avg_delivery_days, late_delivery_pct, avg_review_score
FROM workspace.gold.agg_state_summary
WHERE orders >= 100
ORDER BY late_delivery_pct DESC
LIMIT 10
""",
"5. Review score: late vs on-time delivered orders": """
SELECT CASE WHEN is_late THEN 'late' ELSE 'on_time' END AS delivery,
       COUNT(*) AS orders,
       ROUND(AVG(review_score), 2) AS avg_review_score
FROM workspace.gold.fact_orders
WHERE order_status = 'delivered' AND is_late IS NOT NULL AND review_score IS NOT NULL
GROUP BY 1
""",
"6. Repeat customer rate": """
WITH c AS (
  SELECT customer_unique_id, COUNT(*) AS orders
  FROM workspace.gold.fact_orders
  WHERE order_status NOT IN ('canceled', 'unavailable')
  GROUP BY 1
)
SELECT COUNT(*) AS customers,
       SUM(CASE WHEN orders > 1 THEN 1 ELSE 0 END) AS repeat_customers,
       ROUND(100 * AVG(CASE WHEN orders > 1 THEN 1 ELSE 0 END), 2) AS repeat_rate_pct
FROM c
""",
}

for title, sql in queries.items():
    print(title)
    display(spark.sql(sql))

# COMMAND ----------

