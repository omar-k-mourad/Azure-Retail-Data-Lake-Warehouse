-- Exploring a delivered extract with SQL, before any processing (FR-04).
-- Spark SQL over the raw CSV files: run in any notebook attached to lh_retail, in a %%sql cell,
-- one statement per cell. Replace the date with the extract you want to look at.

CREATE OR REPLACE TEMPORARY VIEW raw_orders
USING csv OPTIONS (path 'Files/raw/extracts/2018-08-01/olist_orders_dataset.csv',
                   header 'true', multiLine 'true', escape '"');

-- Size and time span of the extract
SELECT COUNT(*) AS orders, MIN(order_purchase_timestamp) AS first_purchase,
       MAX(order_purchase_timestamp) AS last_purchase
FROM raw_orders;

-- Order statuses as the shop reported them that night
SELECT order_status, COUNT(*) AS orders
FROM raw_orders GROUP BY order_status ORDER BY orders DESC;

-- Missing values in the lifecycle dates (optional fields, so not errors)
SELECT SUM(CASE WHEN order_approved_at = '' OR order_approved_at IS NULL THEN 1 ELSE 0 END) AS not_approved,
       SUM(CASE WHEN order_delivered_carrier_date = '' OR order_delivered_carrier_date IS NULL THEN 1 ELSE 0 END) AS not_shipped,
       SUM(CASE WHEN order_delivered_customer_date = '' OR order_delivered_customer_date IS NULL THEN 1 ELSE 0 END) AS not_delivered
FROM raw_orders;

-- Orders placed on the extract's own day
SELECT COUNT(*) AS orders_that_day
FROM raw_orders WHERE to_date(order_purchase_timestamp) = DATE '2018-08-01';
