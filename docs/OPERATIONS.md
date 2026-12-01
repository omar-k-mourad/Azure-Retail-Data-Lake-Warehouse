# Operations

How the platform is run, watched and recovered. Setup: [fabric/README.md](../fabric/README.md).

## Daily run

`pl_daily` runs every night: the shop's export (simulated), then `nb_ingest`, then `nb_transform`, each starting only when the previous one succeeded. A run takes about five minutes. Nothing needs to be done by hand; the report shows the new day when the run is green.

| Task | How |
|---|---|
| Run now | Open `pl_daily` → **Run** |
| Process the current extract again | Run `nb_ingest`, then `nb_transform`. Nothing changes: the MERGE finds every row identical |
| Rebuild the curated tables | `nb_transform` with `full_refresh = True` (keys are renumbered 1…n) |
| Pause the platform | `pl_daily` → **Schedule** → Off |

## Watching it

**Monitor** (left bar) lists every pipeline and notebook run with status, duration and output. The audit tables hold the history; on the SQL analytics endpoint:

```sql
-- The last ten runs: status, rule failures and what changed
SELECT TOP 10 extract_date, status, duration_seconds, failed_rules, critical_failures,
       JSON_VALUE(changes, '$.fact_sales.inserted') AS sales_lines_inserted,
       JSON_VALUE(changes, '$.fact_sales.updated')  AS sales_lines_updated,
       note
FROM dbo.pipeline_runs ORDER BY started_at_utc DESC;

-- Rules whose failure rate rose since the previous run (drift)
WITH r AS (
    SELECT rule_id, rule_name, severity, failure_rate_pct, executed_at_utc,
           LAG(failure_rate_pct) OVER (PARTITION BY rule_id ORDER BY executed_at_utc) AS previous_pct,
           ROW_NUMBER() OVER (PARTITION BY rule_id ORDER BY executed_at_utc DESC) AS newest
    FROM dbo.dq_results
)
SELECT rule_id, rule_name, severity, previous_pct, failure_rate_pct
FROM r WHERE newest = 1 AND failure_rate_pct > COALESCE(previous_pct, 0)
ORDER BY failure_rate_pct - COALESCE(previous_pct, 0) DESC;

-- What the last run quarantined
SELECT q.entity, q.rule_id, q.action, COUNT(*) AS row_count
FROM dbo.dq_quarantine q
WHERE q.run_id = (SELECT TOP 1 run_id FROM dbo.pipeline_runs ORDER BY started_at_utc DESC)
GROUP BY q.entity, q.rule_id, q.action;
```

To be told of failures without watching: in `pl_daily`, add an **Office 365 Outlook** (or **Teams**) activity on the **On failure** path of `Transform`.

## When a run fails

Nothing is published by a failed run, so the report and the SQL views keep showing the last good day.

| Where it failed | Meaning | What to do |
|---|---|---|
| `Shop export` | The simulator could not write the extract | Read the notebook output; usually `Files/source` or `Files/libs` is missing |
| `Ingest`, `FileNotFoundError` | No complete extract yet | The shop has not delivered; run again when `_ready.json` exists |
| `Ingest`, row count differs | A file could not be read completely | Check the file in `Files/raw/extracts/<day>`; ask the shop to deliver again |
| `Transform`, `FAILED_QUALITY` | A CRITICAL rule failed: the extract is broken | The output and `dq_quarantine` show the rows. The shop delivers the day again; then run `nb_ingest` and `nb_transform` |
| `Transform`, `FAILED_CHECKS` | The star schema did not reconcile | A defect in the transformation: investigate before rerunning |
| HTTP 430 `TooManyRequestsForCapacity` | The capacity had no free Spark session | The activity retries twice, two minutes apart; if it still fails, close open notebooks and run again |

## Demo

The platform starts the demo at 31 Jul 2018; each run delivers the next day of August.

1. **Before:** the report's Latest Sale Date is 31 Jul 2018; on the SQL endpoint, the last query in `rpt_views.sql` returns 105,401 sale lines.
2. **Run** `pl_daily`. Show the three activities running in turn and the output of `Shop export`: the day's orders placed, shipped and delivered.
3. **After:** refresh the report: 1 Aug 2018, more sales and orders. `pipeline_runs` shows the change: on 1 Aug, 347 sale lines inserted and 691 updated (orders that moved on, e.g. from shipped to delivered).
4. **A broken delivery:** run `nb_shop_export` with `faulty = True`, then `nb_ingest` and `nb_transform`. The transform stops with `FAILED_QUALITY` (rule DQ07: an order listed twice); the report is unchanged. Run `nb_shop_export` with `redeliver = True`, then `nb_ingest` and `nb_transform`: the day goes through.

**Back to 31 Jul for a rehearsal:** `nb_shop_export` with `reset = True`, then `nb_ingest`, then `nb_transform` with `full_refresh = True`. Set the parameters back to `False` afterwards.
