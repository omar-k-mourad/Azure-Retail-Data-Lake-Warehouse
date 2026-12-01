# Delivery status (honest implementation boundary)

_Last updated: 1 Dec 2026. The full explanation is the Project Guide ([PROJECT_GUIDE.html](PROJECT_GUIDE.html); also published as a private page at claude.ai/artifact/96AzjTT6SjU7Hjn5qV11Zn)._

## Verified against the live Azure subscription (Azure for Students)

| Area | Evidence | Result |
|---|---|---|
| Raw zone | `raw` container, 9 Olist CSVs, SHA256-verified (26 Nov) | ✅ |
| Processed + curated in ADLS | sync uploads with MD5 verification; all 14 data files byte-identical to local | ✅ |
| Curated validation from ADLS | `reports/azure_validation/*.json` (grain, PK, FK, orphans) | ✅ 18/18, run 4 times |
| **3 consecutive end-to-end cloud runs** | `reports/orchestration/orchestration_history.csv`, `three_run_evidence_console.txt`, `audit/orchestration/` | ✅ 3/3 SUCCEEDED; curated content hash identical across all 3 |
| Analytical SQL over ADLS (≥10 queries) | `reports/analytics/azure_*/` | ✅ 14/14 OK, 100% < 10 s (max cold 7.3–9.8 s) |
| Security (positive + negative) | `reports/security/security_test_*.json` | ✅ 13/13: anonymous blocked (401); analyst read-only on curated; write/delete/raw/processed/audit denied (403) |
| **Azure SQL warehouse** (`sqldb-depi-retail`, serverless, Entra-only) | `reports/warehouse/*.json` | ✅ 11/11: row counts + total sales = curated, 4 enforced FKs, 4 `rpt` views |
| **Analytics on the warehouse** | `reports/analytics/warehouse_*` | ✅ 14/14 < 0.65 s; answers identical to DuckDB over ADLS |
| **Data Factory** `PL_Retail_EndToEnd` | `reports/adf/adf_run_history.csv`, ADF Monitor, `dw.LoadAudit` | ✅ **3/3 consecutive successful runs** (28 Nov, 110–121 s each: 5 parallel copies ADLS → stg, transactional swap, success record) + deliberate failure demo (missing fact file → alert blob in `audit/alerts`, pipeline Failed, warehouse kept the last good load). The SQL server allows Azure services (team decision, 28 Nov) |
| **Processing in Azure** (Container Apps job `caj-depi-retail-pipeline`) | `audit/runs/`, `audit/latest/run_manifest.json`, Log Analytics | ✅ 30 Nov: reads `raw` in place, writes processed/curated/audit directly; SUCCESS in 14 s; curated content hash identical to the PC-published layer, 0 rows changed; forced reprocess identical |
| **Daily schedule, whole flow in Azure** (`TR_Daily_0200_UTC` → `PL_Retail_EndToEnd`) | ADF Monitor, `reports/adf/adf_run_history.csv`, `audit/adf/runs/` | ✅ 30 Nov: job + warehouse load 246 s; unchanged data 84 s (load skipped, SQL stays paused); copy-failure demo and job-failure test both Failed with alert, warehouse untouched. Trigger started; first scheduled run 1 Dec 02:00 UTC |
| **Simulated live feed, event-driven runs** (replay job → `raw/extracts/<day>/` → `TR_Raw_Extract_Ready` → `PL_Retail_EndToEnd`) | `raw/extracts/`, `audit/adf/runs/`, `audit/latest/run_manifest.json` | ✅ 1 Dec: base extract (31 Jul 2018) → pipeline started by the event, Succeeded in 188 s, warehouse loaded (105,401 fact rows). 1 Aug → 194 s, warehouse loaded; change summary: 347 sales lines inserted, 691 updated (status changes), 0 removed; 311 new customers, 98 products, 6 sellers. `-Reset` → back to 31 Jul in 176 s. An extract after the last activity reproduces the full archive exactly (local check) |
| **Databricks** notebooks NB_01–03 | `databricks/notebooks/` | 🟡 imported; serverless Spark runs; lake access needs the UC storage credential (identity-sync issue) |
| Failure alerting | `reports/orchestration/alerts/ALERT_*.json` (deliberate failure demo) | ✅ alert file + notification + non-zero exit |
| Audit trail in cloud | `audit` container: runs, quality history, quarantine, drift, orchestration, alerts | ✅ |

## Verified locally

- **24/24 tests pass** (Python 3.11 venv): 12 original + 12 for idempotency, incremental surrogate keys, failure handling (missing file, missing archive, atomic publish), quarantine isolation, `WARN` flagging and drift detection.
- **Idempotency:** an unchanged source gives `SKIPPED_NO_CHANGE`; forced reprocessing produces byte-identical Parquet.
- **Incremental:** stable surrogate keys; the first run on the real data reproduced the published curated layer exactly (0 inserted, updated or removed).
- **Cross-layer reconciliation:** raw = processed = validated + rejected for all 9 entities, and curated = validated source.
- **38 DQ rules** (was 26): 0 CRITICAL/HIGH failures; 4 `WARN` rules flag 223 rows (2 payments with installments < 1, 166 orders with a carrier date before the purchase date, 42 geolocations outside Brazil, 13 products with an untranslated category).

## Not running: target-platform services

| Service | Status | Why |
|---|---|---|
| Synapse workspace (Serverless SQL, Spark, Pipelines) | ❌ not deployed | The subscription policy allows only austriaeast, belgiumcentral, denmarkeast, spaincentral and uaenorth. Synapse exists only in spaincentral (`UnsupportedRegion` for this subscription) and uaenorth (`SqlServerRegionDoesNotAllowProvisioning`). Both are confirmed in the activity log (26 Nov). |
| Dedicated SQL Pool | replaced | Azure SQL Database serverless is the warehouse (FR-10 met) |
| Budget alert | ✅ active | 50 USD on resource group and subscription, alerts at 10/50/80/100% |
| Analyst RBAC with a real second identity | ⏳ script ready (`azure/configure_analyst_acl.ps1`) | needs a second user or a service principal in the tenant; the access model is already proven with a read-only user-delegation SAS |

How each substitute differs from Synapse: [ARCHITECTURE.md](ARCHITECTURE.md) and [ANALYTICS.md](ANALYTICS.md). The Synapse design itself is kept in `archive/synapse_design/`. **Do not present local compute as Synapse or Spark execution.**

## Remaining work

1. **Let Spark read the lake (team decision pending).** Tried 28 Nov: bootstrapping the Unity Catalog storage credential as the Data Factory identity (temporarily a workspace admin) fails with "Management API token must be provided for service principal admin user login"; reverted. A second workspace elsewhere is impossible: of the allowed regions, Databricks is offered only in UAE North. Open routes: the university Databricks admin; serverless notebooks doing lake I/O through the storage SDK with per-container tokens; a service principal from an app registration; or a grant on the shared metastore. NB_02 and `scripts/run_databricks_job.py` are already serverless-ready.
2. Second identity for the RBAC test.
3. Put the repository in Git and push to the team repository (NFR-06); the CI workflow is ready.
4. Raw-file SQL exploration script (FR-04, US-04).
5. Final deliverables: Azure portal screenshots and the presentation. The architecture diagram is updated (`docs/architecture.drawio`).
