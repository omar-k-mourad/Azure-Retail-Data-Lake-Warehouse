# Architecture

## The scenario

Olist, a Brazilian e-commerce marketplace, exports the tables of its order system every night: orders, order lines, payments, reviews, customers, products and sellers. The data team needs a daily star schema that analysts query in SQL and managers read in Power BI, with data quality checked before anything is published.

Olist's public dataset is historical (Sep 2016 – Oct 2018), so a simulator plays the shop: the platform starts with the history to 31 Jul 2018 and receives August 2018 one day at a time.

## Overview

```mermaid
flowchart LR
  subgraph SHOP[The shop - simulated]
    SRC[(Files/source<br/>order system)] --> EXP[nb_shop_export<br/>nightly export]
  end
  subgraph LH[Fabric workspace - lakehouse lh_retail]
    RAW[(raw<br/>Files/raw/extracts/day<br/>CSV, append-only)]
    ING[nb_ingest<br/>Spark]
    PRO[(processed<br/>Files/processed<br/>Delta, typed)]
    TRN[nb_transform<br/>Spark]
    CUR[(curated<br/>Tables: star schema<br/>Delta)]
    AUD[(audit<br/>Tables: pipeline_runs,<br/>dq_results, dq_quarantine)]
  end
  EXP --> RAW --> ING --> PRO --> TRN
  TRN --> CUR
  TRN --> AUD
  CUR --> SQL[SQL analytics endpoint<br/>rpt views, 14 queries]
  CUR --> BI[Power BI<br/>Direct Lake]
  PL([pl_daily: export → ingest → transform<br/>daily schedule]) -.-> EXP
```

| Component | Role | Why this choice |
|---|---|---|
| Lakehouse `lh_retail` | One store for files and Delta tables | Spark, the SQL endpoint and Power BI all read the same Delta files; nothing is copied between systems |
| `raw` (Files) | The extracts exactly as delivered | Never changed, so any day can be processed again |
| `nb_ingest` (Spark) | raw → processed: trim, type, record file order | Separates "can we read it" from "is it valid"; each layer can be rerun alone |
| `processed` (Delta, Files) | Typed copy of the newest extract | Input of the quality gate; not exposed to analysts |
| `nb_transform` (Spark) | 38 rules, quarantine, star schema, checks, MERGE | All business logic in one place, on an engine that scales |
| `curated` (Delta, Tables) | The star schema | What SQL and Power BI read |
| Audit tables | Run log, rule results, quarantined rows | Operations can query the history in SQL and chart it |
| Pipeline `pl_daily` | Runs the three steps in order, on a schedule | One place to see, retry and schedule the daily load |
| SQL analytics endpoint | T-SQL over the Delta tables | Analysts use SQL; no separate warehouse to load |
| Power BI (Direct Lake) | The sales report | Reads the Delta tables directly; shows a new day as soon as it is published |

Spark does all the processing so that the same code serves 100 thousand or 100 million order lines. At today's volume a single machine would be faster; the design is for the shop's growth.

## Source contract

Each night the shop delivers a **full extract**: every table as it stood at the end of the day, as CSV with a header row, in `Files/raw/extracts/<YYYY-MM-DD>/`. The file names are Olist's (`olist_orders_dataset.csv`, …). `_ready.json` is written **last**; an extract without it is incomplete and ignored. Reference data that rarely changes (`olist_geolocation_dataset.csv`, `product_category_name_translation.csv`) comes only with the first, base extract.

In production the export would be a Data Factory Copy activity from the shop's database into the same folder; the simulator (`nb_shop_export`, using `src/retail_dwh/replay.py`) writes exactly what such a copy would. It never leaks the future: deliveries, reviews and status changes after the day are removed and each order's status rolled back to what it was that evening.

## Processing

### Ingest (raw → processed)

The newest complete extract is read with Spark (multi-line CSV, so review comments with line breaks stay intact). Strings are trimmed and empty strings become null; timestamps, integers and decimals are typed. Two columns are added: `_source_row` (file order, needed by the keep-first duplicate rule) and `_extract_date`. Each table is written as Delta with overwrite, read back, and its row count compared with the file. Reference files are processed once and kept until a new version arrives.

### Transform (processed → curated)

1. **Quality gate.** 38 rules ([DATA_QUALITY.md](DATA_QUALITY.md)) run in a fixed order; each rule sees only rows that passed the earlier ones, so every rejected row has one reason. CRITICAL and HIGH failures are removed, WARN failures kept and flagged; all go to `dq_quarantine`.
2. **Star schema** ([DATA_MODEL.md](DATA_MODEL.md)). Surrogate keys are **stable**: a customer, product or seller already in the curated table keeps its key, a new one gets the next number. Dim Date covers every day from the first to the last purchase.
3. **Checks before publishing.** Keys unique, no orphan foreign keys, grain unique, order lines reconcile (processed = fact + rejected), total sales reconcile. Any CRITICAL rule or failed check stops the run: nothing is written and the report keeps showing the last good day.
4. **Publish with MERGE.** Each curated table is merged on its natural key: new rows inserted, rows whose values changed updated (an order that shipped today), identical rows untouched. Running the same day twice therefore changes nothing, and Delta's operation metrics give the day's change counts. The first load, or `full_refresh = True`, rebuilds the tables instead.
5. **Layout.** Fact Sales is partitioned by `year` and `month` and Z-ordered by `product_key` after each load, so queries that filter on a period or a product read fewer files.
6. **Run log.** One row per run in `pipeline_runs` (also for failed runs), with the change counts.

Delta commits each table atomically, but not several tables together. Because every check runs before the first write, a run either publishes all five tables or none, unless the write itself fails midway; rerunning the day then completes it, since MERGE is idempotent.

## Lakehouse layout

| Path | Format | Written by |
|---|---|---|
| `Files/source/` | CSV | the shop (simulated) |
| `Files/libs/` | the package wheel | setup (used by the simulator) |
| `Files/raw/extracts/<day>/` | CSV + `_ready.json` | the shop export |
| `Files/processed/<entity>/` | Delta | `nb_ingest` |
| `Tables/dim_*`, `Tables/fact_sales` | Delta | `nb_transform` |
| `Tables/pipeline_runs`, `dq_results`, `dq_quarantine` | Delta | `nb_transform` |

## Security

- Everyone signs in with their Microsoft Entra ID account; there are no keys, passwords or connection strings in the code or the workspace.
- Workspace roles separate duties: the data team are **Members** or **Contributors** (edit notebooks, run the pipeline); analysts get **Viewer**, or only the report and read access to the SQL endpoint through item sharing, so they cannot change data or code.
- Data is encrypted at rest and in transit by OneLake.

## Monitoring

- **Monitor** (Fabric): every pipeline and notebook run with status, duration and output.
- `pipeline_runs`: status, rules, failures and change counts per run; `dq_results`: every rule's result per run, so a rule whose failure rate creeps up is visible; `dq_quarantine`: the rows themselves.
- A failed notebook fails the pipeline run, which Monitor shows in red; an **On failure** path with an Outlook or Teams activity can notify the team.

Queries: [OPERATIONS.md](OPERATIONS.md).

## Cost

The trial capacity is free for 60 days. A paid F2 capacity costs about 0.38 USD per hour while it is running (Spain Central list price, Dec 2026); runs consume its capacity rather than adding cost. A daily batch of a few minutes therefore suits a capacity that is paused outside working hours, or a shared capacity that other workloads also use.

## History

The Phase 1 plan used Azure Synapse Analytics, which the Azure for Students subscription refuses in every allowed region. A second iteration rebuilt the platform from separate Azure services; it ran, but Spark could not reach the lake. Fabric, Synapse's successor, provides all layers in one workspace with Spark reading the lakehouse directly. Both earlier designs are in [`archive/`](../archive).
