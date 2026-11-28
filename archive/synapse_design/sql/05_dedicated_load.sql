-- Dedicated SQL Pool load template. Requires a running pool and valid storage credential.
-- Idempotent reload strategy for this small project: clear target tables before COPY.
-- This is not an atomic swap; execute only after curated DQ gate passed and with one active run.
TRUNCATE TABLE dbo.FactSales;
TRUNCATE TABLE dbo.DimDate;
TRUNCATE TABLE dbo.DimStore;
TRUNCATE TABLE dbo.DimCustomer;
TRUNCATE TABLE dbo.DimProduct;
-- Preferred auth: Synapse workspace managed identity granted Storage Blob Data Reader on curated.
-- Validate COPY INTO support and credential setup in your workspace before execution.
COPY INTO dbo.DimProduct
FROM 'https://<storage-account>.dfs.core.windows.net/<container>/curated/dim_product/'
WITH (FILE_TYPE='PARQUET', CREDENTIAL=(IDENTITY='Managed Identity'));
COPY INTO dbo.DimCustomer
FROM 'https://<storage-account>.dfs.core.windows.net/<container>/curated/dim_customer/'
WITH (FILE_TYPE='PARQUET', CREDENTIAL=(IDENTITY='Managed Identity'));
COPY INTO dbo.DimStore
FROM 'https://<storage-account>.dfs.core.windows.net/<container>/curated/dim_store/'
WITH (FILE_TYPE='PARQUET', CREDENTIAL=(IDENTITY='Managed Identity'));
COPY INTO dbo.DimDate
FROM 'https://<storage-account>.dfs.core.windows.net/<container>/curated/dim_date/'
WITH (FILE_TYPE='PARQUET', CREDENTIAL=(IDENTITY='Managed Identity'));
COPY INTO dbo.FactSales
FROM 'https://<storage-account>.dfs.core.windows.net/<container>/curated/fact_sales/'
WITH (FILE_TYPE='PARQUET', CREDENTIAL=(IDENTITY='Managed Identity'));
