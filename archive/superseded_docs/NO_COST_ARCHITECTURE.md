# No-cost architecture variant

```mermaid
flowchart TD
  A[Existing ADLS Gen2 raw container] -->|download / local source archive| B[Local Python + pandas pipeline]
  B --> C[Processed Parquet]
  B --> D[Curated Star Schema Parquet]
  B --> E[Quality / quarantine / reconciliation / manifests]
  C -->|Azure CLI Entra ID upload| F[ADLS processed container]
  D -->|Azure CLI Entra ID upload| G[ADLS curated container]
  E -->|Azure CLI Entra ID upload| H[ADLS audit container]
```

This architecture is a practical no-additional-compute-cost execution path. It retains the Azure Data Lake as the cloud storage layer while moving compute to the user's local machine. It is not equivalent to running Synapse Spark, Serverless SQL, or Synapse Pipelines. The original Synapse assets remain under `synapse/` and `sql/` for a future eligible environment.
