-- Business views on the lakehouse SQL analytics endpoint (the Fabric "warehouse").
-- Same views as the Azure SQL version (sql/10_azure_sql_warehouse.sql), but they read the
-- Delta tables written by nb_pipeline directly: no staging tables, no copy, no swap.
-- Run in: lakehouse lh_retail -> SQL analytics endpoint -> New SQL query.
-- If the editor rejects GO, select one block at a time and press Run.

CREATE SCHEMA rpt;
GO

-- Every sale line with its dimensions (the base of the other views).
CREATE OR ALTER VIEW rpt.vw_sales_detail AS
SELECT f.order_id, f.order_item_id, d.full_date AS order_date, d.[year], d.[quarter], d.[month], d.month_name,
       p.product_id, COALESCE(p.product_category_name_english, p.product_category_name, 'unknown') AS category,
       c.customer_unique_id, c.customer_city, c.customer_state,
       s.seller_id AS store_id, s.seller_city AS store_city, s.seller_state AS store_state,
       f.order_status, f.sales_amount, f.freight_value
FROM dbo.fact_sales f
JOIN dbo.dim_date d     ON f.date_key = d.date_key
JOIN dbo.dim_product p  ON f.product_key = p.product_key
JOIN dbo.dim_customer c ON f.customer_key = c.customer_key
JOIN dbo.dim_store s    ON f.store_key = s.store_key;
GO

-- US-01: monthly revenue by store and product category.
CREATE OR ALTER VIEW rpt.vw_monthly_sales_by_store_category AS
SELECT [year], [month], store_id, store_state, category,
       SUM(sales_amount) AS revenue, COUNT_BIG(*) AS items_sold, COUNT(DISTINCT order_id) AS orders
FROM rpt.vw_sales_detail
WHERE order_status NOT IN ('canceled', 'unavailable')
GROUP BY [year], [month], store_id, store_state, category;
GO

-- US-02: customer purchase history (orders and total spend per customer).
CREATE OR ALTER VIEW rpt.vw_customer_purchase_history AS
SELECT customer_unique_id, customer_state,
       COUNT(DISTINCT order_id) AS orders, COUNT_BIG(*) AS items,
       SUM(sales_amount) AS total_item_spend, MIN(order_date) AS first_order_date, MAX(order_date) AS last_order_date
FROM rpt.vw_sales_detail
GROUP BY customer_unique_id, customer_state;
GO

-- US-03: top products, categories and stores in one view.
CREATE OR ALTER VIEW rpt.vw_top_performers AS
SELECT 'product' AS entity_type, product_id AS entity_id, SUM(sales_amount) AS revenue,
       RANK() OVER (ORDER BY SUM(sales_amount) DESC) AS revenue_rank
FROM rpt.vw_sales_detail WHERE order_status NOT IN ('canceled', 'unavailable') GROUP BY product_id
UNION ALL
SELECT 'category', category, SUM(sales_amount), RANK() OVER (ORDER BY SUM(sales_amount) DESC)
FROM rpt.vw_sales_detail WHERE order_status NOT IN ('canceled', 'unavailable') GROUP BY category
UNION ALL
SELECT 'store', store_id, SUM(sales_amount), RANK() OVER (ORDER BY SUM(sales_amount) DESC)
FROM rpt.vw_sales_detail WHERE order_status NOT IN ('canceled', 'unavailable') GROUP BY store_id;
GO

-- Demo check: run before and after a new day.
-- Expected: 31 Jul 105,401 lines, 12,736,812.37 | 1 Aug 105,748, 12,777,366.17 | 7 Aug 107,878, 13,034,605.70
SELECT COUNT(*) AS sale_lines, MAX(order_date) AS latest_sale_date,
       CAST(SUM(sales_amount) AS DECIMAL(18, 2)) AS total_sales
FROM rpt.vw_sales_detail;
