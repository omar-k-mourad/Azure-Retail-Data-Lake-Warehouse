-- Analytical queries over the curated star schema (DuckDB dialect).
-- Executed by scripts/run_analytics.py against either the local curated layer or
-- directly against ADLS Gen2 (az://curated/...), replacing Synapse Serverless SQL
-- (SQL over lake files without loading them). The T-SQL version for the warehouse is
-- sql/11_warehouse_analytics_tsql.sql.
-- Views fact_sales, dim_product, dim_customer, dim_store, dim_date are created by the runner.
-- Revenue = item price (sales_amount); freight is reported separately; canceled and
-- unavailable orders are excluded from revenue KPIs unless stated otherwise.

-- name: Q01_monthly_revenue_and_mom_growth
WITH monthly AS (
    SELECT d.year, d.month, SUM(f.sales_amount) AS revenue, COUNT(DISTINCT f.order_id) AS orders
    FROM fact_sales f JOIN dim_date d ON f.date_key = d.date_key
    WHERE f.order_status NOT IN ('canceled', 'unavailable')
    GROUP BY d.year, d.month
)
SELECT year, month, ROUND(revenue, 2) AS revenue, orders,
       ROUND(100.0 * (revenue - LAG(revenue) OVER (ORDER BY year, month))
             / NULLIF(LAG(revenue) OVER (ORDER BY year, month), 0), 2) AS mom_growth_pct
FROM monthly ORDER BY year, month;

-- name: Q02_top_10_categories_by_revenue
SELECT COALESCE(p.product_category_name_english, p.product_category_name, 'unknown') AS category,
       ROUND(SUM(f.sales_amount), 2) AS revenue, COUNT(*) AS items_sold,
       ROUND(100.0 * SUM(f.sales_amount) / SUM(SUM(f.sales_amount)) OVER (), 2) AS revenue_share_pct
FROM fact_sales f JOIN dim_product p ON f.product_key = p.product_key
WHERE f.order_status NOT IN ('canceled', 'unavailable')
GROUP BY 1 ORDER BY revenue DESC LIMIT 10;

-- name: Q03_revenue_by_customer_state
SELECT c.customer_state, ROUND(SUM(f.sales_amount), 2) AS revenue,
       COUNT(DISTINCT c.customer_unique_id) AS customers,
       ROUND(SUM(f.sales_amount) / COUNT(DISTINCT f.order_id), 2) AS avg_order_value
FROM fact_sales f JOIN dim_customer c ON f.customer_key = c.customer_key
WHERE f.order_status NOT IN ('canceled', 'unavailable')
GROUP BY c.customer_state ORDER BY revenue DESC;

-- name: Q04_top_20_sellers_with_rank
SELECT s.seller_id, s.seller_state, ROUND(SUM(f.sales_amount), 2) AS revenue,
       COUNT(DISTINCT f.order_id) AS orders,
       RANK() OVER (ORDER BY SUM(f.sales_amount) DESC) AS revenue_rank
FROM fact_sales f JOIN dim_store s ON f.store_key = s.store_key
WHERE f.order_status NOT IN ('canceled', 'unavailable')
GROUP BY s.seller_id, s.seller_state ORDER BY revenue DESC LIMIT 20;

-- name: Q05_seller_revenue_concentration_pareto
WITH seller_rev AS (
    SELECT store_key, SUM(sales_amount) AS revenue FROM fact_sales
    WHERE order_status NOT IN ('canceled', 'unavailable') GROUP BY store_key
), ranked AS (
    SELECT revenue, NTILE(10) OVER (ORDER BY revenue DESC) AS decile FROM seller_rev
)
SELECT decile, COUNT(*) AS sellers, ROUND(SUM(revenue), 2) AS revenue,
       ROUND(100.0 * SUM(revenue) / (SELECT SUM(revenue) FROM seller_rev), 2) AS revenue_share_pct
FROM ranked GROUP BY decile ORDER BY decile;

-- name: Q06_order_status_distribution
SELECT order_status, COUNT(*) AS item_rows, COUNT(DISTINCT order_id) AS orders,
       ROUND(SUM(sales_amount), 2) AS item_value,
       ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct_of_items
FROM fact_sales GROUP BY order_status ORDER BY item_rows DESC;

-- name: Q07_freight_to_price_ratio_by_customer_state
SELECT c.customer_state, ROUND(SUM(f.freight_value), 2) AS freight,
       ROUND(SUM(f.sales_amount), 2) AS revenue,
       ROUND(100.0 * SUM(f.freight_value) / NULLIF(SUM(f.sales_amount), 0), 2) AS freight_pct_of_price
FROM fact_sales f JOIN dim_customer c ON f.customer_key = c.customer_key
GROUP BY c.customer_state ORDER BY freight_pct_of_price DESC;

-- name: Q08_repeat_customer_rate
WITH per_customer AS (
    SELECT c.customer_unique_id, COUNT(DISTINCT f.order_id) AS orders
    FROM fact_sales f JOIN dim_customer c ON f.customer_key = c.customer_key
    GROUP BY c.customer_unique_id
)
SELECT COUNT(*) AS customers,
       SUM(CASE WHEN orders > 1 THEN 1 ELSE 0 END) AS repeat_customers,
       ROUND(100.0 * SUM(CASE WHEN orders > 1 THEN 1 ELSE 0 END) / COUNT(*), 2) AS repeat_rate_pct,
       MAX(orders) AS max_orders_by_one_customer
FROM per_customer;

-- name: Q09_basket_size_and_average_order_value
WITH orders AS (
    SELECT order_id, COUNT(*) AS items, SUM(sales_amount) AS item_value,
           SUM(sales_amount + freight_value) AS value_with_freight
    FROM fact_sales WHERE order_status NOT IN ('canceled', 'unavailable')
    GROUP BY order_id
)
SELECT COUNT(*) AS orders, ROUND(AVG(items), 3) AS avg_items_per_order,
       ROUND(AVG(item_value), 2) AS avg_order_value,
       ROUND(AVG(value_with_freight), 2) AS avg_order_value_with_freight,
       ROUND(MEDIAN(item_value), 2) AS median_order_value
FROM orders;

-- name: Q10_revenue_by_weekday
SELECT dayofweek(d.full_date) AS weekday_num, dayname(d.full_date) AS weekday,
       ROUND(SUM(f.sales_amount), 2) AS revenue, COUNT(DISTINCT f.order_id) AS orders
FROM fact_sales f JOIN dim_date d ON f.date_key = d.date_key
WHERE f.order_status NOT IN ('canceled', 'unavailable')
GROUP BY 1, 2 ORDER BY 1;

-- name: Q11_quarterly_revenue_by_top_5_categories
WITH top5 AS (
    SELECT p.product_category_name_english AS category
    FROM fact_sales f JOIN dim_product p ON f.product_key = p.product_key
    WHERE p.product_category_name_english IS NOT NULL
    GROUP BY 1 ORDER BY SUM(f.sales_amount) DESC LIMIT 5
)
SELECT d.year, d.quarter, p.product_category_name_english AS category,
       ROUND(SUM(f.sales_amount), 2) AS revenue
FROM fact_sales f
JOIN dim_product p ON f.product_key = p.product_key
JOIN dim_date d ON f.date_key = d.date_key
WHERE p.product_category_name_english IN (SELECT category FROM top5)
  AND f.order_status NOT IN ('canceled', 'unavailable')
GROUP BY d.year, d.quarter, category ORDER BY d.year, d.quarter, revenue DESC;

-- name: Q12_cross_state_vs_same_state_sales
SELECT CASE WHEN c.customer_state = s.seller_state THEN 'same_state' ELSE 'cross_state' END AS route,
       COUNT(*) AS item_rows, ROUND(SUM(f.sales_amount), 2) AS revenue,
       ROUND(AVG(f.freight_value), 2) AS avg_freight
FROM fact_sales f
JOIN dim_customer c ON f.customer_key = c.customer_key
JOIN dim_store s ON f.store_key = s.store_key
GROUP BY 1 ORDER BY revenue DESC;

-- name: Q13_price_band_distribution
SELECT CASE WHEN sales_amount < 50 THEN '1: <50'
            WHEN sales_amount < 100 THEN '2: 50-99'
            WHEN sales_amount < 200 THEN '3: 100-199'
            WHEN sales_amount < 500 THEN '4: 200-499'
            ELSE '5: 500+' END AS price_band,
       COUNT(*) AS items, ROUND(SUM(sales_amount), 2) AS revenue
FROM fact_sales GROUP BY 1 ORDER BY 1;

-- name: Q14_cumulative_revenue_running_total
SELECT d.full_date::DATE AS day, ROUND(SUM(f.sales_amount), 2) AS daily_revenue,
       ROUND(SUM(SUM(f.sales_amount)) OVER (ORDER BY d.full_date), 2) AS cumulative_revenue
FROM fact_sales f JOIN dim_date d ON f.date_key = d.date_key
WHERE f.order_status NOT IN ('canceled', 'unavailable')
GROUP BY d.full_date ORDER BY d.full_date;
