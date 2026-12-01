# azure_version: the platform built from separate Azure services

The second iteration of the project (26 Nov – 1 Dec 2026), replaced by the Microsoft Fabric platform in [`fabric/`](../../fabric). It ran end to end in Azure and is kept as a record of that work. Nothing here is used by the current platform.

## What it was

| Layer | Service |
|---|---|
| Lake | Azure Data Lake Storage Gen2, containers `source`, `raw`, `processed`, `curated`, `audit` |
| Processing | The pandas package (`src/retail_dwh`) as an Azure Container Apps job, image built with Docker and stored in Azure Container Registry |
| Orchestration | Azure Data Factory, started by a storage event when a daily extract landed, plus a daily schedule |
| Warehouse | Azure SQL Database (serverless), loaded by five Data Factory copies and a swap procedure |
| Spark | Azure Databricks notebooks, never able to read the lake (the university's shared Unity Catalog refused the storage credential) |
| Monitoring | Log Analytics and audit files |

It cost 3.06 USD from 1 Nov to 1 Dec 2026.

## Why it was replaced

The Phase 1 design used Azure Synapse Analytics, which the Azure for Students subscription refuses in every allowed region. Each Synapse service was replaced by a separate Azure service, which worked but needed about a dozen resources, a container image, role assignments, a firewall rule and a copy step into the warehouse. Spark never ran on the data.

Microsoft Fabric is the successor to Synapse. It provides the lake, Spark, pipelines, the SQL endpoint and Power BI in one workspace, and its Spark reads the lakehouse directly. The current platform therefore runs all processing on Spark, as the Phase 1 design intended.

## Contents

| Path | Content |
|---|---|
| `adf/` | Data Factory pipelines, datasets, linked services, triggers |
| `azure/` | PowerShell: deployment, daily replay, lake upload and sync, budgets, analyst access |
| `Dockerfile`, `.dockerignore` | The processing image |
| `scripts/` | Orchestrator, warehouse loader, analytics runner, security tests, validation |
| `sql/` | DuckDB and T-SQL analytics, the Azure SQL warehouse DDL |
| `databricks/` | PySpark notebooks NB_01–NB_03, the origin of the Fabric Spark notebooks |
| `reports/` | Evidence from the Azure runs |
| `docs/` | The documentation of this version, including the Project Guide and the discussion guides |
