-- Run as a Synapse SQL administrator in the dedicated pool database after creating the pool tables.
-- Replace <synapse-workspace-name> with the actual Synapse workspace name.
CREATE USER [<synapse-workspace-name>] FROM EXTERNAL PROVIDER;
GRANT ADMINISTER DATABASE BULK OPERATIONS TO [<synapse-workspace-name>];
GRANT INSERT ON OBJECT::dbo.DimProduct TO [<synapse-workspace-name>];
GRANT INSERT ON OBJECT::dbo.DimCustomer TO [<synapse-workspace-name>];
GRANT INSERT ON OBJECT::dbo.DimStore TO [<synapse-workspace-name>];
GRANT INSERT ON OBJECT::dbo.DimDate TO [<synapse-workspace-name>];
GRANT INSERT ON OBJECT::dbo.FactSales TO [<synapse-workspace-name>];
-- Also grant the workspace managed identity Storage Blob Data Reader on the ADLS container.
