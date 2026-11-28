-- Run after warehouse load; save results and timings as evidence.
SELECT 'DimProduct' AS table_name, COUNT_BIG(*) AS row_count FROM dbo.DimProduct
UNION ALL SELECT 'DimCustomer', COUNT_BIG(*) FROM dbo.DimCustomer
UNION ALL SELECT 'DimStore', COUNT_BIG(*) FROM dbo.DimStore
UNION ALL SELECT 'DimDate', COUNT_BIG(*) FROM dbo.DimDate
UNION ALL SELECT 'FactSales', COUNT_BIG(*) FROM dbo.FactSales;

-- Orphan checks (must return zero for every dimension key).
SELECT COUNT_BIG(*) AS orphan_product_keys FROM dbo.FactSales f LEFT JOIN dbo.DimProduct d ON f.product_key=d.product_key WHERE d.product_key IS NULL;
SELECT COUNT_BIG(*) AS orphan_customer_keys FROM dbo.FactSales f LEFT JOIN dbo.DimCustomer d ON f.customer_key=d.customer_key WHERE d.customer_key IS NULL;
SELECT COUNT_BIG(*) AS orphan_store_keys FROM dbo.FactSales f LEFT JOIN dbo.DimStore d ON f.store_key=d.store_key WHERE d.store_key IS NULL;
SELECT COUNT_BIG(*) AS orphan_date_keys FROM dbo.FactSales f LEFT JOIN dbo.DimDate d ON f.date_key=d.date_key WHERE d.date_key IS NULL;

-- Fact grain duplicate check (must return zero).
SELECT COUNT_BIG(*) AS duplicate_grain_groups FROM (
 SELECT order_id, order_item_id FROM dbo.FactSales GROUP BY order_id, order_item_id HAVING COUNT_BIG(*) > 1
) x;
