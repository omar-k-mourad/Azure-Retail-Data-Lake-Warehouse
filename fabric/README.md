# fabric: the platform on Microsoft Fabric

The same retail platform as the Azure version (branch `python-package-migration-and-monitoring`), rebuilt on Microsoft Fabric. Fabric is Microsoft's successor to Synapse: the lake, Spark, pipelines, the warehouse and Power BI live in one workspace, with one sign-in and no infrastructure to manage.

The Python package (`src/retail_dwh`: 38 quality rules, quarantine, star schema, stable keys, replay) is **unchanged**. Only where it runs changes.

## What it looks like

```mermaid
flowchart LR
  subgraph W[Fabric workspace: DEPI Retail Fabric]
    subgraph LH[Lakehouse lh_retail]
      SRC[(Files/source<br/>the shop: full Olist)]
      RAW[(Files/raw/extracts/day<br/>append-only)]
      PR[(Files/processed)]
      CU[(Files/curated)]
      AU[(Files/audit<br/>runs · rules · quarantine)]
      T[(Tables: 4 dims + fact_sales<br/>Delta)]
    end
    P1[nb_replay<br/>next day] --> P2[nb_pipeline<br/>38 rules · star schema]
    PL([pl_daily<br/>pipeline + schedule]) --> P1
    SQL[SQL analytics endpoint<br/>rpt views]
    BI[Power BI report<br/>Direct Lake]
  end
  SRC --> P1 --> RAW --> P2
  P2 --> PR & CU & AU
  P2 --> T
  T --> SQL
  T --> BI
```

| Azure version | Fabric version |
|---|---|
| Storage account, 5 containers, role assignments | One lakehouse `lh_retail` (folders under `Files`) |
| Container Apps job + Docker image + registry + WSL build | Notebook `nb_pipeline` loads the package from one uploaded file |
| Replay job + `replay_next_day.ps1` | Notebook `nb_replay` |
| Data Factory pipeline, event trigger, daily trigger | Pipeline `pl_daily` (two notebook steps) with a schedule |
| Azure SQL + 5 copies + swap procedure + firewall | SQL analytics endpoint over the Delta tables: no copy |
| Log Analytics + audit files | Fabric Monitor + the same audit files |
| No dashboard | Power BI report on the star schema |
| Databricks Spark (blocked) | Spark is built in: `nb_pipeline` writes the Delta tables with it |

## Set it up (website only, about 30 minutes)

Have these files ready on your PC:

| File | Where it is |
|---|---|
| `archive.zip` (43 MB) | `data\source\archive.zip` |
| `depi_retail_data_platform-1.0.0-py3-none-any.whl` (28 KB) | `dist\` (rebuild with `.\.venv\Scripts\python.exe -m pip wheel . --no-deps -w dist`) |
| `nb_replay.ipynb`, `nb_pipeline.ipynb` | `fabric\notebooks\` |
| `rpt_views.sql` | `fabric\sql\` |

### 1. Start the free trial

1. Open <https://app.fabric.microsoft.com> and sign in with your university account.
2. Profile picture (top right) → **Start trial** (it may say *Start Power BI trial*) → confirm.
3. Check: the profile now shows **Trial status** with days left.

If the button gives an error, the university has turned trials off: stop here and use the Azure version.

### 2. Create the workspace

1. Left bar → **Workspaces** → **+ New workspace**.
2. Name: `DEPI Retail Fabric`.
3. **Advanced** → License mode: **Trial** (or *Fabric capacity*) → pick **your own** trial capacity → **Apply**.

The list can show other people's trial capacities (`Trial-<start time UTC>-…`). Do not use them: their owners control them and their jobs share the compute. Yours is listed under gear → **Admin portal** → **Capacity settings** → **Trial**. If *Trial* cannot be selected, the trial did not come with a capacity: stop and check step 1.

### 3. Create the lakehouse and upload the files

1. In the workspace: **+ New item** → **Lakehouse** → name `lh_retail` → **Create**.
2. In the explorer on the left, next to **Files**: **…** → **New subfolder** → `libs`. Again → `source`.
3. On `libs`: **…** → **Upload** → **Upload files** → the `.whl` file.
4. On `source`: **…** → **Upload** → **Upload files** → `archive.zip` (a few minutes on a slow connection). Check that it shows about 43 MB, not 0 B.

**If the upload times out** (slow connection): copy the 9 CSVs from the Azure version's `source` container instead; inside Microsoft's network this takes seconds. On the PC, create a read-only link that expires after two days:

```powershell
$exp = (Get-Date).ToUniversalTime().AddDays(2).ToString("yyyy-MM-ddTHH:mmZ")
az storage container generate-sas --account-name depiretaildata2026 --name source --permissions rl --expiry $exp --auth-mode login --as-user -o tsv
```

Then, in `nb_replay` (after step 4), add a temporary first code cell, paste the printed token into `SAS`, run only that cell (Shift+Enter) and **delete the cell** so the token is not saved:

```python
import os, shutil, urllib.request

SAS = "PASTE_HERE"
URL = "https://depiretaildata2026.blob.core.windows.net/source"
DEST = "/lakehouse/default/Files/source"
NAMES = ["olist_customers_dataset.csv", "olist_geolocation_dataset.csv", "olist_order_items_dataset.csv",
         "olist_order_payments_dataset.csv", "olist_order_reviews_dataset.csv", "olist_orders_dataset.csv",
         "olist_products_dataset.csv", "olist_sellers_dataset.csv", "product_category_name_translation.csv"]

os.makedirs(DEST, exist_ok=True)
for name in NAMES:
    with urllib.request.urlopen(f"{URL}/{name}?{SAS.lstrip('?')}") as src, open(f"{DEST}/{name}", "wb") as out:
        shutil.copyfileobj(src, out, 8 << 20)
    print(f"{name}: {os.path.getsize(f'{DEST}/{name}'):,} bytes")
```

`nb_replay` then finds the 9 files and does not need `archive.zip`.

### 4. Import and attach the notebooks

1. Back in the workspace: **Import** → **Notebook** → **From this computer** → select both `.ipynb` files.
2. Open `nb_replay`. In the left panel: **Add data items** (or **Lakehouses** → **Add**) → **Existing lakehouse** → `lh_retail`. Check that the left panel now shows `lh_retail` with **Tables** and **Files**. Each notebook needs this; a notebook without it fails with `Package not found in Files/libs`.
3. The first code cell should show the label **Parameters**. If not: hover it → **…** → **Toggle parameter cell**.
4. Do the same for `nb_pipeline`.

### 5. First run, by hand

1. `nb_replay` → **Run all**. Expected: `Extract 2018-07-31 (base) landed …`, 92,909 orders and 105,401 order lines. The first run also unpacks `archive.zip` into `Files/source`. The first Spark start takes up to a minute.
2. `nb_pipeline` → **Run all**. Expected: `"status": "SUCCESS"`, 38 rules, 4 WARN failures, `Delta tables published`, `fact_sales` 105,401 rows, latest sale date 2018-07-31.
3. Open `lh_retail`: **Tables** now lists `dim_customer`, `dim_date`, `dim_product`, `dim_store`, `fact_sales`.

### 6. The pipeline

`nb_replay` is a **Python notebook** (no Spark), so only `nb_pipeline` needs a Spark session. The trial capacity allows few Spark sessions at a time; with both on Spark the second step failed with `TooManyRequestsForCapacity` (HTTP 430). If `nb_replay` opens as *PySpark*, switch it in the **Home** toolbar to **Python 3.11** and save.

1. Workspace → **+ New item** → **Data pipeline** → name `pl_daily`.
2. **Activities** → **Notebook**. In **General** name it `Replay next day`. In **Settings**: notebook `nb_replay`. **Base parameters** fill themselves from the notebook's Parameters cell (`days` 1, `reset` false, `base_date` 2018-07-31): keep them. Leave **Session tag** empty.
3. Add a second **Notebook** activity: name `Process and publish`, notebook `nb_pipeline` (parameter `force` false). Leave **Session tag** empty.
4. Drag the green tick (**On success**) from `Replay next day` to `Process and publish`.
5. Close open notebooks (or **Stop session** in them) so they do not hold Spark capacity, then **Save** → **Run**. Both activities turn green in the output panel (about 2–4 minutes).

If `Process and publish` fails with `Package not found in Files/libs`, `lh_retail` is not attached to `nb_pipeline`: open it, attach the lakehouse in the left panel (step 4), save, run again.
6. Optional: **Schedule** → On, daily, a time → **Apply**. For the demo you can leave it off and press **Run** yourself.

### 7. The warehouse views

1. Open `lh_retail` → top right switch **Lakehouse** to **SQL analytics endpoint**.
2. **New SQL query** → paste `fabric/sql/rpt_views.sql` → **Run**. (If `GO` is rejected, select one block at a time and run it.)
3. Check: `SELECT TOP 10 * FROM rpt.vw_monthly_sales_by_store_category ORDER BY revenue DESC;`

### 8. The Power BI report

1. In the SQL analytics endpoint (or the lakehouse): **New semantic model** → name `sm_retail` → select the 5 tables → **Confirm**.
2. Open the model → **Open data model**. Drag to create 4 relationships (many-to-one), each from `fact_sales` to a dimension: `product_key`, `customer_key`, `store_key`, `date_key`.
3. Select `fact_sales` → **New measure**, once per line:

   ```
   Total Sales = SUM(fact_sales[sales_amount])
   Orders = DISTINCTCOUNT(fact_sales[order_id])
   Avg Order Value = DIVIDE([Total Sales], [Orders])
   Latest Sale Date = MAX(dim_date[full_date])
   ```

4. **New report**. Suggested page:
   - cards: Total Sales, Orders, Avg Order Value, Latest Sale Date;
   - line chart: `dim_date[full_date]` (by month) × Total Sales;
   - bar chart: `dim_product[product_category_name_english]` × Total Sales (top 10);
   - bar chart: `dim_customer[customer_state]` × Orders;
   - table: `fact_sales[order_status]` × Orders.
5. **Save** as `Retail Sales`.

The report reads the Delta tables directly (Direct Lake), so after each pipeline run it shows the new day: refresh the page.

## Demo: a new day arrives

1. Before: the report shows Latest Sale Date **31/07/2018**; in the SQL endpoint run the last query of `rpt_views.sql`.
2. `pl_daily` → **Run**. Show the two activities running; open `Replay next day`'s output (the day's numbers: 311 orders placed, 296 shipped, 258 delivered on 1 Aug).
3. When both are green: refresh the report (Latest Sale Date 01/08/2018, more sales and orders), rerun the SQL query, and open `Files/audit/latest/run_manifest.json` (38 rules, the change summary: 347 sale lines inserted, 691 updated).
4. The first week of August: 1 Aug 311 orders, 2 Aug 302, 3 Aug 314, 4 Aug 245, 5 Aug 276. Weekdays show every kind of change.

**Rehearsals:** open `nb_replay`, set `reset = True` in the Parameters cell, **Run all**, then run `nb_pipeline` (the tables go back to 31 Jul). Set `reset` back to `False`.

## Monitoring

- **Monitor** (left bar): every pipeline and notebook run with status, duration and output.
- `Files/audit`: run manifests (`latest/run_manifest.json`, `runs/<run>/`), rule results and history, quarantine, drift alerts. The same evidence as the Azure version.
- A CRITICAL quality failure raises an error in `nb_pipeline`, so the pipeline run fails and the tables keep their last good version.

## Cost

The trial capacity is free for 60 days. Nothing here runs unless a notebook or the pipeline runs. After the trial, a paid capacity (F2, about 0.36 USD an hour) would have to be paused when not in use.
