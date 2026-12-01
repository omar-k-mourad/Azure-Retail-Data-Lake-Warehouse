# fabric: setting up the platform

Everything the Fabric workspace needs, and how to set it up through the Fabric website (about 45 minutes). What the platform does and why it is built this way: [README](../README.md) and [docs/ARCHITECTURE.md](../docs/ARCHITECTURE.md).

| File | Becomes |
|---|---|
| `notebooks/nb_shop_export.ipynb` | Python notebook: the simulated shop export (not part of the platform) |
| `notebooks/nb_ingest.ipynb` | Spark notebook: raw → processed |
| `notebooks/nb_transform.ipynb` | Spark notebook: quality gate, star schema, checks, publish |
| `sql/rpt_views.sql` | The reporting views on the SQL analytics endpoint |
| `sql/analytics_queries.sql` | The 14 business questions |
| `sql/explore_raw.sql` | Spark SQL to look at a delivered extract before processing (run in a notebook `%%sql` cell) |

You also need, from your PC: `data\source\archive.zip` (the Olist dataset, 43 MB) and the package file `dist\depi_retail_data_platform-1.0.0-py3-none-any.whl`, which the shop simulator uses (build it with `.\.venv\Scripts\python.exe -m pip wheel . --no-deps -w dist`).

## 1. Capacity and workspace

1. Sign in at <https://app.fabric.microsoft.com>. Profile picture → **Start trial** (60 days, free).
2. **Workspaces** → **+ New workspace** → `DEPI Retail Fabric` → **Advanced** → License mode **Trial** → choose **your own** trial capacity → **Apply**.

The capacity list can include other people's trials (`Trial-<start time>-…`). Use only yours: it is listed under gear → **Admin portal** → **Capacity settings** → **Trial**.

## 2. Lakehouse

1. **+ New item** → **Lakehouse** → `lh_retail`.
2. Under **Files**, create the folders `libs` and `source` (**…** → **New subfolder**).
3. Upload the `.whl` to `libs` and `archive.zip` to `source` (**…** → **Upload** → **Upload files**). Check that `archive.zip` shows about 43 MB. If the browser upload times out on a slow connection, the *OneLake file explorer* app for Windows uploads in the background.

## 3. Notebooks

1. Workspace → **Import** → **Notebook** → **From this computer** → the three `.ipynb` files.
2. Open each notebook and attach the lakehouse: left panel → **Add data items** → **Existing lakehouse** → `lh_retail`. Each notebook needs this.
3. In `nb_shop_export` and `nb_transform`, the first code cell must show the label **Parameters** (if not: **…** on the cell → **Toggle parameter cell**).
4. `nb_shop_export` is a **Python** notebook (Home toolbar shows *Python 3.11*); the other two are **PySpark**. Save each.

## 4. First load, by hand

Run each notebook with **Run all**, in this order, and close it before the next one (each open notebook holds Spark capacity):

| Notebook | Expected at the end |
|---|---|
| `nb_shop_export` | `Extract 2018-07-31 (base) delivered …` (the first run also unpacks `archive.zip`) |
| `nb_ingest` | a table of 9 entities, each `loaded`, file rows = processed rows (customers 92,909; order_items 105,401) |
| `nb_transform` | 38 rules: 34 pass, 4 WARN; every check `[PASS]`; `SUCCESS: extract 2018-07-31 published, 105,401 order lines` |

The lakehouse **Tables** now hold `dim_customer`, `dim_date`, `dim_product`, `dim_store`, `fact_sales` (the star schema) and `dq_results`, `dq_quarantine`, `pipeline_runs` (the audit tables).

## 5. The daily pipeline

1. **+ New item** → **Data pipeline** → `pl_daily`.
2. Add three **Notebook** activities and link each to the next with **On success** (the green tick):

   | Activity | Notebook | Settings |
   |---|---|---|
   | `Shop export (simulated)` | `nb_shop_export` | base parameters as filled in (`days` 1, `reset` false, `base_date` 2018-07-31) |
   | `Ingest` | `nb_ingest` | **General** → Retry `2`, Retry interval `120` |
   | `Transform` | `nb_transform` | base parameter `run_id`, type String, value **Add dynamic content** → `@pipeline().RunId`; `full_refresh` false; **General** → Retry `2`, Retry interval `120` |

   The retries cover the trial capacity's Spark limit: when the previous step's Spark session is still closing, a new one can be refused (HTTP 430) for a minute.
3. **Save** → **Run**. All three turn green in about 5 minutes. The report and SQL views show the new day.
4. **Schedule** → daily, e.g. 03:00 → **Apply** (optional; for the demo, press **Run**).

## 6. SQL analytics endpoint

`lh_retail` → switch **Lakehouse** to **SQL analytics endpoint** (top right) → **New SQL query**:

1. Paste and run `sql/rpt_views.sql` (creates schema `rpt` and four views; if `GO` is rejected, run one block at a time).
2. `sql/analytics_queries.sql` holds the 14 business questions; select one and press **Run**.

## 7. Power BI

1. In the SQL analytics endpoint: **New semantic model** → `sm_retail` → select the five star-schema tables.
2. **Open data model**: four relationships from `fact_sales` (many) to each dimension (one), single direction, on `product_key`, `customer_key`, `store_key`, `date_key`.
3. Measures on `fact_sales`:

   ```
   Total Sales = SUM(fact_sales[sales_amount])
   Orders = DISTINCTCOUNT(fact_sales[order_id])
   Avg Order Value = DIVIDE([Total Sales], [Orders])
   Latest Sale Date = MAX(dim_date[full_date])
   ```

4. Model **Settings** → **Refresh** → turn on **Keep your Direct Lake data up to date**.
5. **New report** `Retail Sales`: cards for the four measures (display units *None*), revenue by day, by category, by customer state, orders by status.

## Running it

| Task | How |
|---|---|
| Deliver and process the next day | Run `pl_daily` (or wait for the schedule) |
| Process the current day again | Run `nb_ingest`, then `nb_transform`: nothing changes (the load is idempotent) |
| Rehearsal: back to 31 Jul 2018 | `nb_shop_export` with `reset = True`; then `nb_ingest`; then `nb_transform` with `full_refresh = True`. Set both parameters back. |
| See what happened | **Monitor** (every pipeline and notebook run), the table `pipeline_runs`, and the queries in [docs/OPERATIONS.md](../docs/OPERATIONS.md) |
| A run failed | Open the failed activity in Monitor; the notebook output names the rule or check. Nothing was published, so the report still shows the last good day. |

**Cost:** the trial capacity is free for 60 days. A paid F2 capacity costs about 0.38 USD per hour while it is running, so it would be paused outside working hours.
