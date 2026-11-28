-- Run against Dedicated SQL Pool (dbo schema) or adapt schema names for serverless views.
-- 01 Monthly sales revenue (item price only; freight is separate).
SELECT d.year_num,d.month_num,SUM(f.sales_amount) item_revenue FROM dbo.FactSales f JOIN dbo.DimDate d ON f.date_key=d.date_key GROUP BY d.year_num,d.month_num ORDER BY d.year_num,d.month_num;
-- 02 Top 10 products.
SELECT TOP 10 p.product_id,p.product_category_name_english,SUM(f.sales_amount) revenue FROM dbo.FactSales f JOIN dbo.DimProduct p ON f.product_key=p.product_key GROUP BY p.product_id,p.product_category_name_english ORDER BY revenue DESC;
-- 03 Seller/state revenue.
SELECT s.seller_state,SUM(f.sales_amount) revenue FROM dbo.FactSales f JOIN dbo.DimStore s ON f.store_key=s.store_key GROUP BY s.seller_state ORDER BY revenue DESC;
-- 04 Customer/state revenue.
SELECT c.customer_state,SUM(f.sales_amount) revenue FROM dbo.FactSales f JOIN dbo.DimCustomer c ON f.customer_key=c.customer_key GROUP BY c.customer_state ORDER BY revenue DESC;
-- 05 Freight by seller.
SELECT s.seller_id,SUM(f.freight_value) freight_total FROM dbo.FactSales f JOIN dbo.DimStore s ON f.store_key=s.store_key GROUP BY s.seller_id ORDER BY freight_total DESC;
-- 06 Item counts by order status.
SELECT order_status,COUNT_BIG(*) item_count FROM dbo.FactSales GROUP BY order_status ORDER BY item_count DESC;
-- 07 Average item price by category.
SELECT p.product_category_name_english,AVG(f.sales_amount) avg_item_price FROM dbo.FactSales f JOIN dbo.DimProduct p ON f.product_key=p.product_key GROUP BY p.product_category_name_english ORDER BY avg_item_price DESC;
-- 08 Customer lifetime item spend.
SELECT c.customer_unique_id,SUM(f.sales_amount) lifetime_item_spend FROM dbo.FactSales f JOIN dbo.DimCustomer c ON f.customer_key=c.customer_key GROUP BY c.customer_unique_id ORDER BY lifetime_item_spend DESC;
-- 09 Monthly freight trend.
SELECT d.year_num,d.month_num,SUM(f.freight_value) freight_total FROM dbo.FactSales f JOIN dbo.DimDate d ON f.date_key=d.date_key GROUP BY d.year_num,d.month_num ORDER BY d.year_num,d.month_num;
-- 10 Item counts by category.
SELECT p.product_category_name_english,COUNT_BIG(*) order_item_count FROM dbo.FactSales f JOIN dbo.DimProduct p ON f.product_key=p.product_key GROUP BY p.product_category_name_english ORDER BY order_item_count DESC;
-- 11 Average order value proxy: item price + freight, aggregated by order (not payment events).
WITH order_totals AS (SELECT order_id,SUM(sales_amount+freight_value) order_total FROM dbo.FactSales GROUP BY order_id) SELECT AVG(order_total) avg_order_item_plus_freight FROM order_totals;
-- 12 Monthly seller performance.
SELECT d.year_num,d.month_num,s.seller_state,SUM(f.sales_amount) revenue,COUNT_BIG(*) item_rows FROM dbo.FactSales f JOIN dbo.DimDate d ON f.date_key=d.date_key JOIN dbo.DimStore s ON f.store_key=s.store_key GROUP BY d.year_num,d.month_num,s.seller_state ORDER BY d.year_num,d.month_num,revenue DESC;
