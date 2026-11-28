-- Synapse Dedicated SQL Pool starter DDL.
-- Validate data types and distribution/partition strategy against actual volume.
IF OBJECT_ID('dbo.DimProduct', 'U') IS NULL
BEGIN
CREATE TABLE dbo.DimProduct (
    product_key INT NOT NULL,
    product_id VARCHAR(64) NOT NULL,
    product_category_name VARCHAR(150) NULL,
    product_category_name_english VARCHAR(150) NULL,
    product_weight_g INT NULL,
    product_length_cm INT NULL,
    product_height_cm INT NULL,
    product_width_cm INT NULL
)
WITH (DISTRIBUTION = REPLICATE, HEAP);
END

IF OBJECT_ID('dbo.DimCustomer', 'U') IS NULL
BEGIN
CREATE TABLE dbo.DimCustomer (
    customer_key INT NOT NULL,
    customer_id VARCHAR(64) NOT NULL,
    customer_unique_id VARCHAR(64) NULL,
    customer_city VARCHAR(150) NULL,
    customer_state CHAR(2) NULL
)
WITH (DISTRIBUTION = REPLICATE, HEAP);
END

IF OBJECT_ID('dbo.DimStore', 'U') IS NULL
BEGIN
CREATE TABLE dbo.DimStore (
    store_key INT NOT NULL,
    seller_id VARCHAR(64) NOT NULL,
    seller_city VARCHAR(150) NULL,
    seller_state CHAR(2) NULL
)
WITH (DISTRIBUTION = REPLICATE, HEAP);
END

IF OBJECT_ID('dbo.DimDate', 'U') IS NULL
BEGIN
CREATE TABLE dbo.DimDate (
    date_key INT NOT NULL,
    full_date DATE NOT NULL,
    day_num TINYINT NULL,
    month_num TINYINT NULL,
    month_name VARCHAR(20) NULL,
    quarter_num TINYINT NULL,
    year_num SMALLINT NULL
)
WITH (DISTRIBUTION = REPLICATE, HEAP);
END

IF OBJECT_ID('dbo.FactSales', 'U') IS NULL
BEGIN
CREATE TABLE dbo.FactSales (
    order_id VARCHAR(64) NOT NULL,
    order_item_id INT NOT NULL,
    product_key INT NOT NULL,
    customer_key INT NOT NULL,
    store_key INT NOT NULL,
    date_key INT NOT NULL,
    sales_amount DECIMAL(18,2) NOT NULL,
    freight_value DECIMAL(18,2) NOT NULL,
    order_status VARCHAR(30) NULL
)
WITH (DISTRIBUTION = HASH(order_id), CLUSTERED COLUMNSTORE INDEX);
END
