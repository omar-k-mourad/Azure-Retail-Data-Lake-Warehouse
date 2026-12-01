-- Azure SQL Database warehouse (substitute for the Synapse dedicated SQL pool, FR-10).
-- Executed by scripts/load_warehouse.py; statements are separated by lines containing only GO.
-- Schemas: dw = star schema tables (engineers), rpt = business views (analysts, FR-09).
IF SCHEMA_ID('dw') IS NULL EXEC('CREATE SCHEMA dw');
GO
IF SCHEMA_ID('rpt') IS NULL EXEC('CREATE SCHEMA rpt');
GO
IF OBJECT_ID('dw.DimDate', 'U') IS NULL
CREATE TABLE dw.DimDate (
    date_key        INT          NOT NULL CONSTRAINT PK_DimDate PRIMARY KEY,
    full_date       DATE         NOT NULL,
    [day]           TINYINT      NOT NULL,
    [month]         TINYINT      NOT NULL,
    month_name      VARCHAR(9)   NOT NULL,
    [quarter]       TINYINT      NOT NULL,
    [year]          SMALLINT     NOT NULL
);
GO
IF OBJECT_ID('dw.DimProduct', 'U') IS NULL
CREATE TABLE dw.DimProduct (
    product_key                    BIGINT        NOT NULL CONSTRAINT PK_DimProduct PRIMARY KEY,
    product_id                     VARCHAR(32)   NOT NULL CONSTRAINT UQ_DimProduct_product_id UNIQUE,
    product_category_name          VARCHAR(64)   NULL,
    product_category_name_english  VARCHAR(64)   NULL,
    product_name_length            INT           NULL,
    product_description_length     INT           NULL,
    product_photos_qty             INT           NULL,
    product_weight_g               INT           NULL,
    product_length_cm              INT           NULL,
    product_height_cm              INT           NULL,
    product_width_cm               INT           NULL
);
GO
IF OBJECT_ID('dw.DimCustomer', 'U') IS NULL
CREATE TABLE dw.DimCustomer (
    customer_key              BIGINT       NOT NULL CONSTRAINT PK_DimCustomer PRIMARY KEY,
    customer_id               VARCHAR(32)  NOT NULL CONSTRAINT UQ_DimCustomer_customer_id UNIQUE,
    customer_unique_id        VARCHAR(32)  NOT NULL,
    customer_zip_code_prefix  INT          NOT NULL,
    customer_city             VARCHAR(64)  NOT NULL,
    customer_state            CHAR(2)      NOT NULL
);
GO
IF OBJECT_ID('dw.DimStore', 'U') IS NULL
CREATE TABLE dw.DimStore (
    store_key               BIGINT       NOT NULL CONSTRAINT PK_DimStore PRIMARY KEY,
    seller_id               VARCHAR(32)  NOT NULL CONSTRAINT UQ_DimStore_seller_id UNIQUE,
    seller_zip_code_prefix  INT          NOT NULL,
    seller_city             VARCHAR(64)  NOT NULL,
    seller_state            CHAR(2)      NOT NULL
);
GO
-- Grain: one row per order_id + order_item_id. Foreign keys are ENFORCED by the database,
-- so an orphan key cannot be loaded (K3).
IF OBJECT_ID('dw.FactSales', 'U') IS NULL
CREATE TABLE dw.FactSales (
    order_id       VARCHAR(32)    NOT NULL,
    order_item_id  INT            NOT NULL,
    product_key    BIGINT         NOT NULL CONSTRAINT FK_Fact_Product  REFERENCES dw.DimProduct(product_key),
    customer_key   BIGINT         NOT NULL CONSTRAINT FK_Fact_Customer REFERENCES dw.DimCustomer(customer_key),
    store_key      BIGINT         NOT NULL CONSTRAINT FK_Fact_Store    REFERENCES dw.DimStore(store_key),
    date_key       INT            NOT NULL CONSTRAINT FK_Fact_Date     REFERENCES dw.DimDate(date_key),
    sales_amount   DECIMAL(12, 2) NOT NULL,
    freight_value  DECIMAL(12, 2) NOT NULL,
    order_status   VARCHAR(16)    NOT NULL,
    CONSTRAINT PK_FactSales PRIMARY KEY NONCLUSTERED (order_id, order_item_id)
);
GO
-- Columnstore: compressed, column-oriented storage for analytical scans (NFR-01).
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'CCI_FactSales')
CREATE CLUSTERED COLUMNSTORE INDEX CCI_FactSales ON dw.FactSales;
GO
-- Load audit: one row per warehouse load (NFR-08).
IF OBJECT_ID('dw.LoadAudit', 'U') IS NULL
CREATE TABLE dw.LoadAudit (
    load_id            INT IDENTITY(1,1) PRIMARY KEY,
    pipeline_run_id    VARCHAR(64)   NULL,
    loaded_at_utc      DATETIME2(0)  NOT NULL DEFAULT SYSUTCDATETIME(),
    source             VARCHAR(256)  NOT NULL,
    fact_rows          INT           NOT NULL,
    dim_product_rows   INT           NOT NULL,
    dim_customer_rows  INT           NOT NULL,
    dim_store_rows     INT           NOT NULL,
    dim_date_rows      INT           NOT NULL,
    total_sales        DECIMAL(14, 2) NOT NULL,
    duration_seconds   DECIMAL(9, 2) NULL
);
GO
-- ---------------- business views (rpt schema, FR-09, US-01..03) ----------------
CREATE OR ALTER VIEW rpt.vw_sales_detail AS
SELECT f.order_id, f.order_item_id, d.full_date AS order_date, d.[year], d.[quarter], d.[month], d.month_name,
       p.product_id, COALESCE(p.product_category_name_english, p.product_category_name, 'unknown') AS category,
       c.customer_unique_id, c.customer_city, c.customer_state,
       s.seller_id AS store_id, s.seller_city AS store_city, s.seller_state AS store_state,
       f.order_status, f.sales_amount, f.freight_value
FROM dw.FactSales f
JOIN dw.DimDate d     ON f.date_key = d.date_key
JOIN dw.DimProduct p  ON f.product_key = p.product_key
JOIN dw.DimCustomer c ON f.customer_key = c.customer_key
JOIN dw.DimStore s    ON f.store_key = s.store_key;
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
-- ---------------- analyst role (FR-14 on SQL resources) ----------------
-- Analysts may read the rpt views only: no access to dw tables, no writes.
IF DATABASE_PRINCIPAL_ID('analyst_reader') IS NULL CREATE ROLE analyst_reader;
GO
GRANT SELECT ON SCHEMA::rpt TO analyst_reader;
GO
DENY SELECT, INSERT, UPDATE, DELETE, ALTER ON SCHEMA::dw TO analyst_reader;
GO
-- ---------------- staging + atomic swap (used by Data Factory and scripts/load_warehouse.py) ----------------
-- stg.* tables mirror the curated Parquet files with loose source types; Data Factory Copy
-- activities truncate and fill them. dw.usp_swap_from_staging then converts types and replaces
-- dw.* in ONE transaction (enforced PK/FK reject orphans/duplicates; any error rolls back and
-- the previous warehouse contents stay).
IF SCHEMA_ID('stg') IS NULL EXEC('CREATE SCHEMA stg');
GO
-- full_date is staged as the raw Parquet INT64 timestamp (nanoseconds since 1970-01-01 UTC): that is what
-- the ADF Parquet reader emits. The swap procedure converts it and cross-checks it against date_key.
IF EXISTS (SELECT 1 FROM sys.columns WHERE object_id = OBJECT_ID('stg.DimDate') AND name = 'full_date'
           AND TYPE_NAME(system_type_id) <> 'bigint')
    DROP TABLE stg.DimDate;   -- migrate the earlier DATETIME2 staging column (staging holds no state)
GO
IF OBJECT_ID('stg.DimDate', 'U') IS NULL
CREATE TABLE stg.DimDate (full_date BIGINT NULL, date_key BIGINT NULL, [day] INT NULL, [month] INT NULL,
    month_name VARCHAR(16) NULL, [quarter] INT NULL, [year] INT NULL);
GO
IF OBJECT_ID('stg.DimProduct', 'U') IS NULL
CREATE TABLE stg.DimProduct (product_key BIGINT NULL, product_id VARCHAR(64) NULL, product_category_name VARCHAR(128) NULL,
    product_name_lenght FLOAT NULL, product_description_lenght FLOAT NULL, product_photos_qty FLOAT NULL,
    product_weight_g FLOAT NULL, product_length_cm FLOAT NULL, product_height_cm FLOAT NULL, product_width_cm FLOAT NULL,
    product_category_name_english VARCHAR(128) NULL);
GO
IF OBJECT_ID('stg.DimCustomer', 'U') IS NULL
CREATE TABLE stg.DimCustomer (customer_key BIGINT NULL, customer_id VARCHAR(64) NULL, customer_unique_id VARCHAR(64) NULL,
    customer_zip_code_prefix BIGINT NULL, customer_city VARCHAR(128) NULL, customer_state VARCHAR(8) NULL);
GO
IF OBJECT_ID('stg.DimStore', 'U') IS NULL
CREATE TABLE stg.DimStore (store_key BIGINT NULL, seller_id VARCHAR(64) NULL, seller_zip_code_prefix BIGINT NULL,
    seller_city VARCHAR(128) NULL, seller_state VARCHAR(8) NULL);
GO
IF OBJECT_ID('stg.FactSales', 'U') IS NULL
CREATE TABLE stg.FactSales (order_id VARCHAR(64) NULL, order_item_id BIGINT NULL, product_key BIGINT NULL,
    customer_key BIGINT NULL, store_key BIGINT NULL, date_key BIGINT NULL, sales_amount FLOAT NULL,
    freight_value FLOAT NULL, order_status VARCHAR(32) NULL);
GO
CREATE OR ALTER PROCEDURE dw.usp_swap_from_staging @pipeline_run_id VARCHAR(64) = NULL, @source VARCHAR(256) = 'curated'
AS
BEGIN
    SET NOCOUNT ON; SET XACT_ABORT ON;
    DECLARE @t0 DATETIME2 = SYSUTCDATETIME();
    IF NOT EXISTS (SELECT 1 FROM stg.FactSales) THROW 50001, 'stg.FactSales is empty: nothing to load', 1;
    BEGIN TRANSACTION;
        DELETE FROM dw.FactSales; DELETE FROM dw.DimStore; DELETE FROM dw.DimCustomer;
        DELETE FROM dw.DimProduct; DELETE FROM dw.DimDate;
        INSERT INTO dw.DimDate (date_key, full_date, [day], [month], month_name, [quarter], [year])
            SELECT CAST(date_key AS INT), CAST(DATEADD(SECOND, CAST(full_date / 1000000000 AS INT), '19700101') AS DATE),
                   [day], [month], month_name, [quarter], [year] FROM stg.DimDate;
        IF EXISTS (SELECT 1 FROM dw.DimDate WHERE CONVERT(INT, CONVERT(CHAR(8), full_date, 112)) <> date_key)
            THROW 50003, 'DimDate full_date does not match date_key after conversion', 1;
        INSERT INTO dw.DimProduct (product_key, product_id, product_category_name, product_category_name_english,
                product_name_length, product_description_length, product_photos_qty, product_weight_g,
                product_length_cm, product_height_cm, product_width_cm)
            SELECT product_key, product_id, product_category_name, product_category_name_english,
                   CAST(product_name_lenght AS INT), CAST(product_description_lenght AS INT), CAST(product_photos_qty AS INT),
                   CAST(product_weight_g AS INT), CAST(product_length_cm AS INT), CAST(product_height_cm AS INT),
                   CAST(product_width_cm AS INT)
            FROM stg.DimProduct;
        INSERT INTO dw.DimCustomer SELECT customer_key, customer_id, customer_unique_id, CAST(customer_zip_code_prefix AS INT),
            customer_city, customer_state FROM stg.DimCustomer;
        INSERT INTO dw.DimStore SELECT store_key, seller_id, CAST(seller_zip_code_prefix AS INT), seller_city, seller_state FROM stg.DimStore;
        INSERT INTO dw.FactSales SELECT order_id, CAST(order_item_id AS INT), product_key, customer_key, store_key,
            CAST(date_key AS INT), CAST(ROUND(sales_amount, 2) AS DECIMAL(12,2)), CAST(ROUND(freight_value, 2) AS DECIMAL(12,2)),
            order_status FROM stg.FactSales;
        -- reconciliation inside the transaction: counts must match staging exactly
        IF (SELECT COUNT_BIG(*) FROM dw.FactSales) <> (SELECT COUNT_BIG(*) FROM stg.FactSales)
           OR (SELECT COUNT_BIG(*) FROM dw.DimProduct) <> (SELECT COUNT_BIG(*) FROM stg.DimProduct)
           OR (SELECT COUNT_BIG(*) FROM dw.DimCustomer) <> (SELECT COUNT_BIG(*) FROM stg.DimCustomer)
           OR (SELECT COUNT_BIG(*) FROM dw.DimStore) <> (SELECT COUNT_BIG(*) FROM stg.DimStore)
           OR (SELECT COUNT_BIG(*) FROM dw.DimDate) <> (SELECT COUNT_BIG(*) FROM stg.DimDate)
            THROW 50002, 'Row-count reconciliation failed between staging and warehouse', 1;
        INSERT INTO dw.LoadAudit (pipeline_run_id, source, fact_rows, dim_product_rows, dim_customer_rows, dim_store_rows,
                dim_date_rows, total_sales, duration_seconds)
            SELECT @pipeline_run_id, @source, (SELECT COUNT(*) FROM dw.FactSales), (SELECT COUNT(*) FROM dw.DimProduct),
                   (SELECT COUNT(*) FROM dw.DimCustomer), (SELECT COUNT(*) FROM dw.DimStore), (SELECT COUNT(*) FROM dw.DimDate),
                   (SELECT SUM(sales_amount) FROM dw.FactSales), DATEDIFF(MILLISECOND, @t0, SYSUTCDATETIME()) / 1000.0;
    COMMIT TRANSACTION;
    TRUNCATE TABLE stg.FactSales; TRUNCATE TABLE stg.DimProduct; TRUNCATE TABLE stg.DimCustomer;
    TRUNCATE TABLE stg.DimStore; TRUNCATE TABLE stg.DimDate;
END;
GO
