-- Dedicated SQL Pool: execute as a security administrator after Entra group is available.
-- CREATE USER [<Analyst-Entra-Group>] FROM EXTERNAL PROVIDER;
CREATE ROLE retail_analyst;
ALTER ROLE retail_analyst ADD MEMBER [<Analyst-Entra-Group>];
GRANT SELECT ON SCHEMA::dbo TO retail_analyst;
-- Do not grant INSERT/UPDATE/DELETE/ALTER/CONTROL or membership in db_datawriter/db_owner.
-- If raw external objects are created in another schema, do not grant access to that schema.
