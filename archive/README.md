# archive

Material that is no longer part of the working system but is kept for reference. Nothing here is run by the current scripts, and nothing here should be deployed.

| Folder | Content | Why it is kept |
|---|---|---|
| `synapse_design/synapse/` | Synapse notebooks, pipeline and linked services | The original Phase 1 target design |
| `synapse_design/sql/` | `01`–`08`: Synapse serverless profiling and views, dedicated-pool DDL, loads, security and validation | Shows the planned Synapse SQL layer; superseded by `sql/10` and `sql/11` |
| `synapse_design/azure/` | `main.bicep`, `deploy.ps1`, `create_adls_storage.sh`, the Synapse deployment guide and cost notes | Infrastructure-as-code for Synapse, which the Azure for Students subscription refuses |
| `synapse_design/architecture_synapse_design.drawio` | The original architecture diagram | Compare with the deployed design in `docs/architecture.drawio` |
| `synapse_design/spark_transform_starter.py` | An early Spark starter function | Superseded by `databricks/notebooks/` |
| `superseded_docs/` | No-cost-stage runbook and architecture, the patch roadmap (P01–P08) and `patches.yaml`, the Synapse acceptance checklist, the first data-quality review, the first analytics note | Written before the warehouse, Data Factory and Databricks existed; their content has been folded into the current `docs/` |
| `early_evidence/` | Local validation of 26 Nov (26 rules, 12 tests) and evidence templates | The project's first verified baseline |

Why Synapse was replaced: [`docs/DELIVERY_STATUS.md`](../docs/DELIVERY_STATUS.md).
