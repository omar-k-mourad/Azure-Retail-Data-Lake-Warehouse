-- Analytical queries on the Azure SQL warehouse (T-SQL port of sql/09_analytics_duckdb.sql).
-- Same 14 business questions, same definitions; run by scripts/run_analytics.py --source warehouse.
-- Runs against the dw.* tables created by sql/10_azure_sql_warehouse.sql; the answers must
-- equal those of the DuckDB version (cross-engine check).
-- Revenue = item price (sales_amount); freight is reported separately; canceled and
-- unavailable orders are excluded from revenue KPIs unless stated otherwise.

-- name: Q01_monthly_revenue_and_mom_growth
WITH monthly AS (
    SELECT d.[year], d.[month], SUM(f.sales_amount) AS revenue, COUNT(DISTINCT f.order_id) AS orders
    FROM dw.FactSales f JOIN dw.DimDate d ON f.date_key = d.date_key
    WHERE f.order_status NOT IN ('canceled', 'unavailable')
    GROUP BY d.[year], d.[month]
)
SELECT [year], [month], ROUND(revenue, 2) AS revenue, orders,
       ROUND(100.0 * (revenue - LAG(revenue) OVER (ORDER BY [year], [month]))
             / NULLIF(LAG(revenue) OVER (ORDER BY [year], [month]), 0), 2) AS mom_growth_pct
FROM monthly ORDER BY [year], [month];

-- name: Q02_top_10_categories_by_revenue
SELECT TOP 10 COALESCE(p.product_category_name_english, p.product_category_name, 'unknown') AS category,
       ROUND(SUM(f.sales_amount), 2) AS revenue, COUNT_BIG(*) AS items_sold,
       ROUND(100.0 * SUM(f.sales_amount) / SUM(SUM(f.sales_amount)) OVER (), 2) AS revenue_share_pct
FROM dw.FactSales f JOIN dw.DimProduct p ON f.product_key = p.product_key
WHERE f.order_status NOT IN ('canceled', 'unavailable')
GROUP BY COALESCE(p.product_category_name_english, p.product_category_name, 'unknown') ORDER BY revenue DESC;

-- name: Q03_revenue_by_customer_state
SELECT c.customer_state, ROUND(SUM(f.sales_amount), 2) AS revenue,
       COUNT(DISTINCT c.customer_unique_id) AS customers,
       ROUND(SUM(f.sales_amount) / COUNT(DISTINCT f.order_id), 2) AS avg_order_value
FROM dw.FactSales f JOIN dw.DimCustomer c ON f.customer_key = c.customer_key
WHERE f.order_status NOT IN ('canceled', 'unavailable')
GROUP BY c.customer_state ORDER BY revenue DESC;

-- name: Q04_top_20_sellers_with_rank
SELECT TOP 20 s.seller_id, s.seller_state, ROUND(SUM(f.sales_amount), 2) AS revenue,
       COUNT(DISTINCT f.order_id) AS orders,
       RANK() OVER (ORDER BY SUM(f.sales_amount) DESC) AS revenue_rank
FROM dw.FactSales f JOIN dw.DimStore s ON f.store_key = s.store_key
WHERE f.order_status NOT IN ('canceled', 'unavailable')
GROUP BY s.seller_id, s.seller_state ORDER BY revenue DESC;

-- name: Q05_seller_revenue_concentration_pareto
WITH seller_rev AS (
    SELECT store_key, SUM(sales_amount) AS revenue FROM dw.FactSales
    WHERE order_status NOT IN ('canceled', 'unavailable') GROUP BY store_key
), ranked AS (
    SELECT revenue, NTILE(10) OVER (ORDER BY revenue DESC) AS decile FROM seller_rev
)
SELECT decile, COUNT_BIG(*) AS sellers, ROUND(SUM(revenue), 2) AS revenue,
       ROUND(100.0 * SUM(revenue) / (SELECT SUM(revenue) FROM seller_rev), 2) AS revenue_share_pct
FROM ranked GROUP BY decile ORDER BY decile;

-- name: Q06_order_status_distribution
SELECT order_status, COUNT_BIG(*) AS item_rows, COUNT(DISTINCT order_id) AS orders,
       ROUND(SUM(sales_amount), 2) AS item_value,
       ROUND(100.0 * COUNT_BIG(*) / SUM(COUNT_BIG(*)) OVER (), 2) AS pct_of_items
FROM dw.FactSales GROUP BY order_status ORDER BY item_rows DESC;

-- name: Q07_freight_to_price_ratio_by_customer_state
SELECT c.customer_state, ROUND(SUM(f.freight_value), 2) AS freight,
       ROUND(SUM(f.sales_amount), 2) AS revenue,
       ROUND(100.0 * SUM(f.freight_value) / NULLIF(SUM(f.sales_amount), 0), 2) AS freight_pct_of_price
FROM dw.FactSales f JOIN dw.DimCustomer c ON f.customer_key = c.customer_key
GROUP BY c.customer_state ORDER BY freight_pct_of_price DESC;

-- name: Q08_repeat_customer_rate
WITH per_customer AS (
    SELECT c.customer_unique_id, COUNT(DISTINCT f.order_id) AS orders
    FROM dw.FactSales f JOIN dw.DimCustomer c ON f.customer_key = c.customer_key
    GROUP BY c.customer_unique_id
)
SELECT COUNT_BIG(*) AS customers,
       SUM(CASE WHEN orders > 1 THEN 1 ELSE 0 END) AS repeat_customers,
       ROUND(100.0 * SUM(CASE WHEN orders > 1 THEN 1 ELSE 0 END) / COUNT_BIG(*), 2) AS repeat_rate_pct,
       MAX(orders) AS max_orders_by_one_customer
FROM per_customer;

-- name: Q09_basket_size_and_average_order_value
WITH orders AS (
    SELECT order_id, COUNT_BIG(*) AS items, SUM(sales_amount) AS item_value,
           SUM(sales_amount + freight_value) AS value_with_freight
    FROM dw.FactSales WHERE order_status NOT IN ('canceled', 'unavailable')
    GROUP BY order_id
), med AS (
    SELECT DISTINCT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY item_value) OVER () AS median_value FROM orders
)
SELECT COUNT_BIG(*) AS orders, ROUND(AVG(CAST(items AS FLOAT)), 3) AS avg_items_per_order,
       ROUND(AVG(item_value), 2) AS avg_order_value,
       ROUND(AVG(value_with_freight), 2) AS avg_order_value_with_freight,
       ROUND(MAX(med.median_value), 2) AS median_order_value
FROM orders CROSS JOIN med;

-- name: Q10_revenue_by_weekday
SELECT (DATEDIFF(DAY, '19000107', d.full_date) % 7) AS weekday_num, DATENAME(WEEKDAY, d.full_date) AS weekday,
       ROUND(SUM(f.sales_amount), 2) AS revenue, COUNT(DISTINCT f.order_id) AS orders
FROM dw.FactSales f JOIN dw.DimDate d ON f.date_key = d.date_key
WHERE f.order_status NOT IN ('canceled', 'unavailable')
GROUP BY (DATEDIFF(DAY, '19000107', d.full_date) % 7), DATENAME(WEEKDAY, d.full_date)
ORDER BY weekday_num;

-- name: Q11_quarterly_revenue_by_top_5_categories
WITH top5 AS (
    SELECT TOP 5 p.product_category_name_english AS category
    FROM dw.FactSales f JOIN dw.DimProduct p ON f.product_key = p.product_key
    WHERE p.product_category_name_english IS NOT NULL
    GROUP BY p.product_category_name_english ORDER BY SUM(f.sales_amount) DESC
)
SELECT d.[year], d.[quarter], p.product_category_name_english AS category,
       ROUND(SUM(f.sales_amount), 2) AS revenue
FROM dw.FactSales f
JOIN dw.DimProduct p ON f.product_key = p.product_key
JOIN dw.DimDate d ON f.date_key = d.date_key
WHERE p.product_category_name_english IN (SELECT category FROM top5)
  AND f.order_status NOT IN ('canceled', 'unavailable')
GROUP BY d.[year], d.[quarter], p.product_category_name_english
ORDER BY d.[year], d.[quarter], revenue DESC;

-- name: Q12_cross_state_vs_same_state_sales
SELECT CASE WHEN c.customer_state = s.seller_state THEN 'same_state' ELSE 'cross_state' END AS route,
       COUNT_BIG(*) AS item_rows, ROUND(SUM(f.sales_amount), 2) AS revenue,
       ROUND(AVG(f.freight_value), 2) AS avg_freight
FROM dw.FactSales f
JOIN dw.DimCustomer c ON f.customer_key = c.customer_key
JOIN dw.DimStore s ON f.store_key = s.store_key
GROUP BY CASE WHEN c.customer_state = s.seller_state THEN 'same_state' ELSE 'cross_state' END
ORDER BY revenue DESC;

-- name: Q13_price_band_distribution
WITH banded AS (
    SELECT sales_amount,
           CASE WHEN sales_amount < 50 THEN '1: <50'
                WHEN sales_amount < 100 THEN '2: 50-99'
                WHEN sales_amount < 200 THEN '3: 100-199'
                WHEN sales_amount < 500 THEN '4: 200-499'
                ELSE '5: 500+' END AS price_band
    FROM dw.FactSales
)
SELECT price_band, COUNT_BIG(*) AS items, ROUND(SUM(sales_amount), 2) AS revenue
FROM banded GROUP BY price_band ORDER BY price_band;

-- name: Q14_cumulative_revenue_running_total
SELECT d.full_date AS [day], ROUND(SUM(f.sales_amount), 2) AS daily_revenue,
       ROUND(SUM(SUM(f.sales_amount)) OVER (ORDER BY d.full_date ROWS UNBOUNDED PRECEDING), 2) AS cumulative_revenue
FROM dw.FactSales f JOIN dw.DimDate d ON f.date_key = d.date_key
WHERE f.order_status NOT IN ('canceled', 'unavailable')
GROUP BY d.full_date ORDER BY d.full_date;
