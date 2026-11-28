-- Replace <storage-account>. Execute in Synapse Serverless SQL.
-- Header-aware CSV parser v2.0. Run row counts for all 9 entities.
SELECT 'customers' entity, COUNT_BIG(*) row_count FROM OPENROWSET(BULK 'raw/olist/customers/olist_customers_dataset.csv', DATA_SOURCE='RetailLakeStorage', FORMAT='CSV', PARSER_VERSION='2.0', HEADER_ROW=TRUE) r
UNION ALL SELECT 'geolocation', COUNT_BIG(*) FROM OPENROWSET(BULK 'raw/olist/geolocation/olist_geolocation_dataset.csv', DATA_SOURCE='RetailLakeStorage', FORMAT='CSV', PARSER_VERSION='2.0', HEADER_ROW=TRUE) r
UNION ALL SELECT 'order_items', COUNT_BIG(*) FROM OPENROWSET(BULK 'raw/olist/order_items/olist_order_items_dataset.csv', DATA_SOURCE='RetailLakeStorage', FORMAT='CSV', PARSER_VERSION='2.0', HEADER_ROW=TRUE) r
UNION ALL SELECT 'payments', COUNT_BIG(*) FROM OPENROWSET(BULK 'raw/olist/payments/olist_order_payments_dataset.csv', DATA_SOURCE='RetailLakeStorage', FORMAT='CSV', PARSER_VERSION='2.0', HEADER_ROW=TRUE) r
UNION ALL SELECT 'reviews', COUNT_BIG(*) FROM OPENROWSET(BULK 'raw/olist/reviews/olist_order_reviews_dataset.csv', DATA_SOURCE='RetailLakeStorage', FORMAT='CSV', PARSER_VERSION='2.0', HEADER_ROW=TRUE) r
UNION ALL SELECT 'orders', COUNT_BIG(*) FROM OPENROWSET(BULK 'raw/olist/orders/olist_orders_dataset.csv', DATA_SOURCE='RetailLakeStorage', FORMAT='CSV', PARSER_VERSION='2.0', HEADER_ROW=TRUE) r
UNION ALL SELECT 'products', COUNT_BIG(*) FROM OPENROWSET(BULK 'raw/olist/products/olist_products_dataset.csv', DATA_SOURCE='RetailLakeStorage', FORMAT='CSV', PARSER_VERSION='2.0', HEADER_ROW=TRUE) r
UNION ALL SELECT 'sellers', COUNT_BIG(*) FROM OPENROWSET(BULK 'raw/olist/sellers/olist_sellers_dataset.csv', DATA_SOURCE='RetailLakeStorage', FORMAT='CSV', PARSER_VERSION='2.0', HEADER_ROW=TRUE) r
UNION ALL SELECT 'category_translation', COUNT_BIG(*) FROM OPENROWSET(BULK 'raw/olist/category_translation/product_category_name_translation.csv', DATA_SOURCE='RetailLakeStorage', FORMAT='CSV', PARSER_VERSION='2.0', HEADER_ROW=TRUE) r;

-- Example profile: null counts for order items.
SELECT COUNT_BIG(*) total_rows,
       SUM(CASE WHEN order_id IS NULL OR LTRIM(RTRIM(order_id))='' THEN 1 ELSE 0 END) null_order_id,
       SUM(CASE WHEN order_item_id IS NULL THEN 1 ELSE 0 END) null_order_item_id
FROM OPENROWSET(BULK 'raw/olist/order_items/olist_order_items_dataset.csv', DATA_SOURCE='RetailLakeStorage', FORMAT='CSV', PARSER_VERSION='2.0', HEADER_ROW=TRUE) r;
