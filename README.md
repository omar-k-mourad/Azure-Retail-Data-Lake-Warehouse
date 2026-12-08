# DEPI Retail Data Platform

A daily batch platform for retail analytics on **Microsoft Fabric**, built for the DEPI Data Engineering graduation project. Each night the shop delivers an extract of its order system; Spark checks it against 38 data-quality rules, builds a star schema and merges it into Delta tables that analysts query in SQL and managers read in Power BI. A broken delivery is stopped before it reaches the report.

**Project documentation:** [Word](docs/DEPI_Project_Documentation_v2.0.docx) · [PDF](docs/DEPI_Project_Documentation_v2.0.pdf) · [presentation](docs/DEPI_Retail_Data_Platform.pptx)

![The Retail Sales report in Power BI](docs/screenshots/09_powerbi_report.png)

## At a glance

![Project infographic: problem, solution, architecture, technology stack, timeline and outcomes](infograph.png)

## The scenario

[Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) is a Brazilian e-commerce marketplace whose public dataset covers about 100,000 orders from 2016 to 2018 in nine tables. Because the data is historical, a simulator plays the shop: the platform starts with the history up to **31 Jul 2018** and then receives **August 2018 one day at a time**, each day exactly as the shop's system would have exported it that night.

## Architecture

```mermaid
flowchart LR
  EXP[Shop export<br/>simulated] --> RAW[(raw<br/>daily extracts<br/>CSV)]
  RAW --> ING[nb_ingest<br/>Spark]
  ING --> PRO[(processed<br/>Delta)]
  PRO --> TRN[nb_transform<br/>Spark<br/>38 rules · star schema<br/>checks · MERGE]
  TRN --> CUR[(curated<br/>star schema<br/>Delta tables)]
  TRN --> AUD[(audit<br/>runs · rule results<br/>quarantine)]
  CUR --> SQL[SQL analytics endpoint<br/>views · 14 queries]
  CUR --> BI[Power BI<br/>Direct Lake]
```

Everything runs in one Fabric workspace: a lakehouse for files and Delta tables, two Spark notebooks, a pipeline that runs them every night, the SQL analytics endpoint and a Power BI report. Spark, SQL and Power BI read the same Delta files, so nothing is copied between systems.

| Design choice | Reason |
|---|---|
| Spark for all processing | The same code scales from 100 thousand to 100 million order lines |
| Layers raw → processed → curated | Raw is never changed, so any day can be reprocessed; each step can be rerun alone |
| Quality gate and checks before publishing | A broken extract never reaches the report; the last good day stays visible |
| `MERGE` into curated | A real incremental load: new rows inserted, changed orders updated, reruns change nothing |
| Stable surrogate keys | A customer, product or seller keeps its key for good, so reports and relationships stay valid |
| Audit as tables | Runs, rule results and quarantined rows can be queried and charted like any other data |

Details: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Results

| | |
|---|---|
| Star schema | Fact Sales at order-line grain: 105,401 lines at 31 Jul 2018, then a few hundred per day (1 Aug: 347 new lines, 691 updated as orders moved on) |
| Daily runs | The base load and eight nightly runs (1–8 Aug 2018), all `SUCCESS`; a faulty delivery (an order listed twice) stopped with `FAILED_QUALITY` and nothing published |
| Data quality | 38 rules; 0 rows rejected; 4 WARN rules flag 174 rows for review |
| Correctness | The Spark star schema equals the tested reference implementation row for row, on the base load and on an incremental day; a rerun changes nothing; a faulty delivery is stopped and the redelivery goes through |
| Analytics | 4 reporting views, 14 business questions in T-SQL (each 1.5–3.4 s on the SQL analytics endpoint), a Power BI report |
| Cost | Runs on the free Fabric trial capacity; a paid F2 capacity would cost about 0.38 USD per hour while running |

## Repository

| Path | Contents |
|---|---|
| [`fabric/`](fabric) | The platform: notebooks, SQL views and queries, and the setup guide |
| [`docs/`](docs) | Project documentation and presentation; architecture, data model, data quality, operations, testing, requirements; [diagrams](docs/diagrams) and [screenshots](docs/screenshots) from Fabric |
| [`src/retail_dwh/`](src/retail_dwh) | The shop simulator and the reference implementation the Spark notebooks are tested against |
| [`tests/`](tests) | Unit tests of the reference package and end-to-end tests of the notebooks on local Spark |
| [`config/`](config) | The data-quality rule catalogue |
| [`data/`](data) | Where the Olist archive goes (not committed) |
| [`archive/`](archive) | Earlier designs: Azure Synapse (planned) and separate Azure services (built, then replaced) |

## Getting started

1. Download the Olist dataset from Kaggle as `data/source/archive.zip`.
2. Set up the Fabric workspace: [fabric/README.md](fabric/README.md).
3. Run the tests locally:

   ```powershell
   py -3.11 -m venv .venv
   .\.venv\Scripts\python.exe -m pip install -e ".[dev]"
   .\.venv\Scripts\python.exe -m pytest -q
   ```

   The notebook tests on local Spark also need Java 17 and `pip install -e ".[dev,spark]"`; see [docs/TESTING.md](docs/TESTING.md).

## Modelling decisions

1. Fact Sales has one row per **order line** (`order_id + order_item_id`).
2. Sales amount is the item price; freight is a separate measure.
3. Payments are **not** joined to the fact: an order can have several items and several payments.
4. Olist has sellers, not physical stores, so Dim Store is a **seller** dimension.

## Documentation

- [Project documentation v2.0](docs/DEPI_Project_Documentation_v2.0.pdf) ([Word](docs/DEPI_Project_Documentation_v2.0.docx)): the full report following the DEPI guidelines, from planning and requirements to design, implementation, testing and the user manual
- [Presentation](docs/DEPI_Retail_Data_Platform.pptx) and [project infographic](infograph.png)
- [Architecture](docs/ARCHITECTURE.md): components, source contract, processing, security, monitoring, cost
- [Data model](docs/DATA_MODEL.md): the star schema, keys, audit tables, views
- [Data quality](docs/DATA_QUALITY.md): the 38 rules, severities, checks, results
- [Operations](docs/OPERATIONS.md): daily run, monitoring queries, failures, demo
- [Testing](docs/TESTING.md)
- [Requirements traceability](docs/REQUIREMENTS_TRACEABILITY.md): every Phase 1 requirement and where it is met
- [Changelog](CHANGELOG.md)

## History

The Phase 1 design used Azure Synapse Analytics, which the Azure for Students subscription refuses in every allowed region. A second version rebuilt the platform from separate Azure services (Container Apps, Data Factory, Azure SQL, Databricks); it ran end to end, but Spark could not reach the lake. Microsoft Fabric, the successor to Synapse, provides all of it in one workspace. Both earlier versions are in [`archive/`](archive).
