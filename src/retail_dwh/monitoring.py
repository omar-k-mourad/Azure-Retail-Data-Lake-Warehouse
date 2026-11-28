"""Run history and data-quality drift monitoring.

Every pipeline run appends one row to ``reports/run_history.csv`` and one row per
rule to ``reports/quality_history.csv``. Each new run is compared with the most
recent *published* run so that data degradation (falling row counts, new rule
failures, rising failure rates) is detected even when no rule fails outright.
"""
from __future__ import annotations

from pathlib import Path

import pandas as pd

# Thresholds are deliberately simple and documented in docs/MONITORING_AND_SECURITY.md.
ROW_COUNT_CHANGE_ALERT_PCT = 10.0      # |delta| of a curated table vs previous published run
FAILURE_RATE_INCREASE_ALERT_PP = 1.0   # percentage-point increase of a rule's failure rate

RUN_HISTORY_COLUMNS = [
    "run_id", "started_at_utc", "completed_at_utc", "duration_seconds", "status",
    "archive_sha256", "rule_count", "failed_rule_count", "critical_failed_rule_count",
    "high_failed_rule_count", "warn_failed_rule_count", "fact_sales_rows",
    "dim_customer_rows", "dim_product_rows", "dim_store_rows", "dim_date_rows",
    "quarantined_rows", "flagged_rows", "curated_published", "drift_alert_count",
    "layer_reconciliation_passed", "error",
]


def _append_csv(path: Path, frame: pd.DataFrame, columns: list[str] | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if columns is not None:
        frame = frame.reindex(columns=columns)
    frame.to_csv(path, mode="a", header=not path.exists(), index=False)


def append_run_history(reports_dir: Path, record: dict) -> None:
    _append_csv(reports_dir / "run_history.csv", pd.DataFrame([record]), RUN_HISTORY_COLUMNS)


def append_quality_history(reports_dir: Path, results: pd.DataFrame) -> None:
    if not results.empty:
        _append_csv(reports_dir / "quality_history.csv", results)


def _last_published_run(reports_dir: Path) -> pd.Series | None:
    path = reports_dir / "run_history.csv"
    if not path.exists():
        return None
    history = pd.read_csv(path)
    published = history[history["curated_published"].astype(str).str.lower() == "true"]
    return None if published.empty else published.iloc[-1]


def detect_drift(reports_dir: Path, current_counts: dict[str, int], results: pd.DataFrame) -> dict:
    """Compare the current run with the last published run and return alerts."""
    previous = _last_published_run(reports_dir)
    report: dict = {
        "baseline_run_id": None,
        "row_count_change_alert_pct": ROW_COUNT_CHANGE_ALERT_PCT,
        "failure_rate_increase_alert_pp": FAILURE_RATE_INCREASE_ALERT_PP,
        "table_row_counts": [],
        "rule_changes": [],
        "alerts": [],
    }
    if previous is None:
        report["note"] = "No previous published run; this run becomes the baseline."
        return report
    report["baseline_run_id"] = previous["run_id"]

    for table, rows in current_counts.items():
        column = f"{table}_rows"
        if column not in previous or pd.isna(previous[column]):
            continue
        before = int(previous[column])
        delta_pct = ((rows - before) / before * 100) if before else (100.0 if rows else 0.0)
        entry = {"table": table, "previous_rows": before, "current_rows": rows,
                 "delta_pct": round(delta_pct, 3)}
        report["table_row_counts"].append(entry)
        if abs(delta_pct) > ROW_COUNT_CHANGE_ALERT_PCT:
            report["alerts"].append(
                f"{table}: row count changed {delta_pct:+.2f}% ({before} -> {rows})"
            )

    quality_path = reports_dir / "quality_history.csv"
    if quality_path.exists() and not results.empty:
        history = pd.read_csv(quality_path)
        base = history[history["run_id"] == previous["run_id"]].set_index("rule_id")
        for _, row in results.iterrows():
            rule = row["rule_id"]
            if rule not in base.index:
                report["rule_changes"].append({"rule_id": rule, "change": "NEW_RULE"})
                continue
            before = base.loc[rule]
            rate_delta = float(row["failure_rate_pct"]) - float(before["failure_rate_pct"])
            if before["status"] == "PASS" and row["status"] == "FAIL":
                report["alerts"].append(
                    f"{rule} ({row['entity']}): newly failing, {int(row['failed_rows'])} rows"
                )
            elif rate_delta > FAILURE_RATE_INCREASE_ALERT_PP:
                report["alerts"].append(
                    f"{rule} ({row['entity']}): failure rate up {rate_delta:.2f} pp"
                )
            if rate_delta:
                report["rule_changes"].append(
                    {"rule_id": rule, "previous_failure_rate_pct": float(before["failure_rate_pct"]),
                     "current_failure_rate_pct": float(row["failure_rate_pct"])}
                )
    return report
