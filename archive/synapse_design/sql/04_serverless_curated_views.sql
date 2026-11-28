-- Run in Synapse Serverless SQL. Replace the storage account and secret placeholder.
IF DB_ID('RetailLake') IS NULL CREATE DATABASE RetailLake;
GO
USE RetailLake;
GO
-- One-time database master key; replace the placeholder with a strong team-approved secret.
IF NOT EXISTS (SELECT 1 FROM sys.symmetric_keys WHERE name='##MS_DatabaseMasterKey##')
    CREATE MASTER KEY ENCRYPTION BY PASSWORD = '<STRONG_DATABASE_MASTER_KEY_PASSWORD>';
IF NOT EXISTS (SELECT 1 FROM sys.database_scoped_credentials WHERE name='WorkspaceIdentity')
    CREATE DATABASE SCOPED CREDENTIAL WorkspaceIdentity WITH IDENTITY='Managed Identity';
GO
IF NOT EXISTS (SELECT 1 FROM sys.external_data_sources WHERE name='RetailLakeStorage')
    CREATE EXTERNAL DATA SOURCE RetailLakeStorage
    WITH (LOCATION='https://<storage-account>.dfs.core.windows.net/<container>', CREDENTIAL=WorkspaceIdentity);
GO
CREATE OR ALTER VIEW dbo.vw_DimProduct AS
SELECT * FROM OPENROWSET(BULK 'curated/dim_product/*.parquet', DATA_SOURCE='RetailLakeStorage', FORMAT='PARQUET') AS p;
GO
CREATE OR ALTER VIEW dbo.vw_DimCustomer AS
SELECT * FROM OPENROWSET(BULK 'curated/dim_customer/*.parquet', DATA_SOURCE='RetailLakeStorage', FORMAT='PARQUET') AS c;
GO
CREATE OR ALTER VIEW dbo.vw_DimStore AS
SELECT * FROM OPENROWSET(BULK 'curated/dim_store/*.parquet', DATA_SOURCE='RetailLakeStorage', FORMAT='PARQUET') AS s;
GO
CREATE OR ALTER VIEW dbo.vw_DimDate AS
SELECT * FROM OPENROWSET(BULK 'curated/dim_date/*.parquet', DATA_SOURCE='RetailLakeStorage', FORMAT='PARQUET') AS d;
GO
CREATE OR ALTER VIEW dbo.vw_FactSales AS
SELECT * FROM OPENROWSET(BULK 'curated/fact_sales/*.parquet', DATA_SOURCE='RetailLakeStorage', FORMAT='PARQUET') AS f;
GO
-- Entra group permissions: create user, then SELECT only on curated views.
-- CREATE USER [<Analyst-Entra-Group>] FROM EXTERNAL PROVIDER;
-- GRANT SELECT ON OBJECT::dbo.vw_DimProduct TO [<Analyst-Entra-Group>];
-- GRANT SELECT ON OBJECT::dbo.vw_DimCustomer TO [<Analyst-Entra-Group>];
-- GRANT SELECT ON OBJECT::dbo.vw_DimStore TO [<Analyst-Entra-Group>];
-- GRANT SELECT ON OBJECT::dbo.vw_DimDate TO [<Analyst-Entra-Group>];
-- GRANT SELECT ON OBJECT::dbo.vw_FactSales TO [<Analyst-Entra-Group>];
