from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import shutil
import uuid

import pandas as pd
import pyarrow.parquet as pq

from .config import ENTITIES
from .io import extract_archive, read_csv, write_frame
from .monitoring import (
    append_quality_history,
    append_run_history,
    detect_drift,
)
from .profiling import profile_archive
from .quality import (
    DataQualityEngine,
    date_is_valid,
    date_not_before,
    foreign_key_exists,
    in_range,
    in_set,
    not_null,
    numeric_nonnegative,
    optional_foreign_key,
    optional_nonnegative,
    unique_by,
    within_bounds,
)
from .transform import DIMENSION_KEYS, build_dimensions, build_fact_sales, clean_entity

CURATED_TABLES = ["dim_product", "dim_customer", "dim_store", "dim_date", "fact_sales"]
# Natural (business) key of each curated table, used for change detection.
CURATED_NATURAL_KEYS = {
    "dim_product": ["product_id"],
    "dim_customer": ["customer_id"],
    "dim_store": ["seller_id"],
    "dim_date": ["date_key"],
    "fact_sales": ["order_id", "order_item_id"],
}
BRAZIL_STATES = {
    "AC", "AL", "AP", "AM", "BA", "CE", "DF", "ES", "GO", "MA", "MT", "MS", "MG", "PA",
    "PB", "PR", "PE", "PI", "RJ", "RN", "RS", "RO", "RR", "SC", "SP", "SE", "TO",
}
ORDER_STATUSES = {
    "created", "approved", "invoiced", "processing", "shipped", "delivered",
    "canceled", "unavailable",
}
PAYMENT_TYPES = {"credit_card", "boleto", "voucher", "debit_card", "not_defined"}
STATE_FILE = Path("state") / "pipeline_state.json"


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def _write_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")


def _read_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _table_file(directory: Path) -> Path | None:
    for suffix in (".parquet", ".csv"):
        candidate = directory / f"data{suffix}"
        if candidate.exists():
            return candidate
    return None


def _read_table(directory: Path) -> pd.DataFrame | None:
    path = _table_file(directory)
    if path is None:
        return None
    return pd.read_parquet(path) if path.suffix == ".parquet" else pd.read_csv(path, low_memory=False)


def _count_rows(path: Path) -> int:
    """Read back a written file and count its rows (independent of the in-memory frame)."""
    if path.suffix == ".parquet":
        return int(pq.ParquetFile(path).metadata.num_rows)
    return int(len(pd.read_csv(path, low_memory=False)))


def _content_hash(frame: pd.DataFrame) -> str:
    """Order-sensitive content hash of a table's values (format independent)."""
    hashed = pd.util.hash_pandas_object(frame.astype(str), index=False).values
    return hashlib.sha256(hashed.tobytes()).hexdigest()


def _write_entity(frame: pd.DataFrame, directory: Path, file_format: str) -> Path:
    # Remove a stale file in the other format so readers never pick up old data.
    for stale in directory.glob("data.*"):
        stale.unlink()
    return write_frame(frame, directory / "data", file_format)


def _publish_curated(tables: dict[str, pd.DataFrame], curated_root: Path,
                     file_format: str, run_id: str) -> dict[str, Path]:
    """Write all curated tables to a staging folder, then swap them in.

    If writing any table fails, the staging folder is discarded and the previously
    published curated layer is left untouched (no partially published star schema).
    """
    staging = curated_root / f"_staging_{run_id}"
    if staging.exists():
        shutil.rmtree(staging)
    try:
        for name, frame in tables.items():
            write_frame(frame, staging / name / "data", file_format)
    except Exception:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    published = {}
    for name in tables:
        target = curated_root / name
        backup = curated_root / f"_previous_{name}_{run_id}"
        if target.exists():
            target.rename(backup)
        (staging / name).rename(target)
        if backup.exists():
            shutil.rmtree(backup)
        published[name] = _table_file(target)
    shutil.rmtree(staging, ignore_errors=True)
    return published


def _change_summary(previous: pd.DataFrame | None, current: pd.DataFrame,
                    keys: list[str]) -> dict:
    """Inserted / updated / unchanged / removed counts by natural key."""
    if previous is None:
        return {"inserted": int(len(current)), "updated": 0, "unchanged": 0,
                "removed": 0, "baseline": "none (initial load)"}
    shared_cols = [c for c in current.columns if c in previous.columns]

    def keyed(frame):
        frame = frame[shared_cols].astype(str)
        frame = frame.assign(_row_hash=pd.util.hash_pandas_object(
            frame.drop(columns=keys), index=False).values)
        return frame[keys + ["_row_hash"]]

    merged = keyed(previous).merge(keyed(current), on=keys, how="outer",
                                   suffixes=("_prev", "_curr"), indicator=True)
    both = merged[merged["_merge"] == "both"]
    updated = int((both["_row_hash_prev"] != both["_row_hash_curr"]).sum())
    return {
        "inserted": int((merged["_merge"] == "right_only").sum()),
        "updated": updated,
        "unchanged": int(len(both) - updated),
        "removed": int((merged["_merge"] == "left_only").sum()),
    }


def _evaluate_filter(dq, frames, rejects, entity, rule_id, name, mask, severity) -> None:
    passed, rejected, _ = dq.evaluate(frames[entity], entity, rule_id, name, mask, severity)
    if not rejected.empty:
        rejects.append(rejected)
    frames[entity] = passed


def _revenue_reconciliation(order_items: pd.DataFrame, payments: pd.DataFrame) -> dict:
    """Compare item-derived order totals with payment totals without assuming equality.

    Olist payment totals can legitimately differ from item totals due to vouchers,
    installments, and business-specific adjustments. This is diagnostic evidence,
    not an automatic row-rejection rule.
    """
    item_totals = order_items.assign(
        item_total=pd.to_numeric(order_items["price"], errors="coerce").fillna(0)
        + pd.to_numeric(order_items["freight_value"], errors="coerce").fillna(0)
    ).groupby("order_id", dropna=False)["item_total"].sum()
    payment_totals = payments.groupby("order_id", dropna=False)["payment_value"].sum()
    comparison = pd.concat(
        [item_totals.rename("item_total"), payment_totals.rename("payment_total")], axis=1
    )
    comparison["delta_payment_minus_items"] = (
        comparison["payment_total"] - comparison["item_total"]
    )
    matched = comparison.dropna(subset=["item_total", "payment_total"])
    tolerance = 0.01
    mismatch = matched["delta_payment_minus_items"].abs() > tolerance
    return {
        "measure_definition": "sum(order_items.price + order_items.freight_value) versus sum(payments.payment_value), grouped by order_id",
        "tolerance": tolerance,
        "orders_with_item_amount": int(item_totals.shape[0]),
        "orders_with_payment_amount": int(payment_totals.shape[0]),
        "orders_with_both_measures": int(len(matched)),
        "orders_with_mismatch_over_tolerance": int(mismatch.sum()),
        "orders_missing_payment_measure": int(comparison["payment_total"].isna().sum()),
        "orders_missing_item_measure": int(comparison["item_total"].isna().sum()),
        "total_item_amount": round(float(item_totals.sum()), 2),
        "total_payment_amount": round(float(payment_totals.sum()), 2),
        "total_delta_payment_minus_items": round(float(payment_totals.sum() - item_totals.sum()), 2),
        "interpretation": "Diagnostic comparison only; investigate mismatches before defining a pass/fail business rule.",
    }


# ---------------------------------------------------------------------------
# data-quality rule catalogue (mirrors config/data_quality_rules.yaml)
# ---------------------------------------------------------------------------

def _row_rules():
    """(entity, rule_id, name, mask_fn, severity), applied sequentially per entity."""
    return [
        ("order_items", "DQ01", "Order ID is not null", lambda x: not_null(x, "order_id"), "CRITICAL"),
        ("order_items", "DQ02", "Order item ID is not null", lambda x: not_null(x, "order_item_id"), "CRITICAL"),
        ("order_items", "DQ03", "Order item business key is unique", lambda x: unique_by(x, ["order_id", "order_item_id"]), "CRITICAL"),
        ("order_items", "DQ04", "Price is numeric and non-negative", lambda x: numeric_nonnegative(x, "price"), "HIGH"),
        ("order_items", "DQ05", "Freight is numeric and non-negative", lambda x: numeric_nonnegative(x, "freight_value"), "HIGH"),
        ("orders", "DQ06", "Order ID is not null", lambda x: not_null(x, "order_id"), "CRITICAL"),
        ("orders", "DQ07", "Order ID is unique", lambda x: unique_by(x, ["order_id"]), "CRITICAL"),
        ("reviews", "DQ08", "Review score is between 1 and 5", lambda x: in_range(x, "review_score", 1, 5), "HIGH"),
        ("products", "DQ09", "Product ID is not null", lambda x: not_null(x, "product_id"), "CRITICAL"),
        ("customers", "DQ10", "Customer ID is not null", lambda x: not_null(x, "customer_id"), "CRITICAL"),
        ("sellers", "DQ11", "Seller ID is not null", lambda x: not_null(x, "seller_id"), "CRITICAL"),
        ("payments", "DQ12", "Payment value is numeric and non-negative", lambda x: numeric_nonnegative(x, "payment_value"), "HIGH"),
        ("orders", "DQ17", "Purchase timestamp is valid and present", lambda x: date_is_valid(x, "order_purchase_timestamp", required=True), "CRITICAL"),
        ("orders", "DQ18", "Customer delivery date is not before purchase date", lambda x: date_not_before(x, "order_purchase_timestamp", "order_delivered_customer_date"), "HIGH"),
        ("products", "DQ22", "Product natural key is unique", lambda x: unique_by(x, ["product_id"]), "CRITICAL"),
        ("customers", "DQ23", "Customer natural key is unique", lambda x: unique_by(x, ["customer_id"]), "CRITICAL"),
        ("sellers", "DQ24", "Seller natural key is unique", lambda x: unique_by(x, ["seller_id"]), "CRITICAL"),
        ("category_translation", "DQ25", "Category translation key is unique", lambda x: unique_by(x, ["product_category_name"]), "CRITICAL"),
        # --- coverage extension (P10): every entity now has at least one rule ---
        ("payments", "DQ27", "Payment business key is unique", lambda x: unique_by(x, ["order_id", "payment_sequential"]), "CRITICAL"),
        ("payments", "DQ28", "Payment type is in the allowed domain", lambda x: in_set(x, "payment_type", PAYMENT_TYPES), "HIGH"),
        ("payments", "DQ29", "Payment installments is at least 1", lambda x: pd.to_numeric(x["payment_installments"], errors="coerce").ge(1), "WARN"),
        ("reviews", "DQ30", "Review business key (review_id, order_id) is unique", lambda x: unique_by(x, ["review_id", "order_id"]), "CRITICAL"),
        ("orders", "DQ31", "Order status is in the allowed domain", lambda x: in_set(x, "order_status", ORDER_STATUSES), "HIGH"),
        ("orders", "DQ32", "Carrier hand-off date is not before purchase date", lambda x: date_not_before(x, "order_purchase_timestamp", "order_delivered_carrier_date"), "WARN"),
        ("customers", "DQ33", "Customer state is a valid Brazilian UF code", lambda x: in_set(x, "customer_state", BRAZIL_STATES), "HIGH"),
        ("sellers", "DQ34", "Seller state is a valid Brazilian UF code", lambda x: in_set(x, "seller_state", BRAZIL_STATES), "HIGH"),
        ("products", "DQ35", "Product weight and dimensions are non-negative when present",
         lambda x: optional_nonnegative(x, "product_weight_g") & optional_nonnegative(x, "product_length_cm")
         & optional_nonnegative(x, "product_height_cm") & optional_nonnegative(x, "product_width_cm"), "HIGH"),
        ("geolocation", "DQ36", "Geolocation zip prefix is not null", lambda x: not_null(x, "geolocation_zip_code_prefix"), "HIGH"),
        ("geolocation", "DQ37", "Geolocation coordinates fall inside Brazil's bounding box",
         lambda x: within_bounds(x, "geolocation_lat", -34.0, 5.5) & within_bounds(x, "geolocation_lng", -74.0, -34.0), "WARN"),
    ]


def _reference_rules():
    """(child, rule_id, name, child_col, parent, parent_col, severity, optional)."""
    return [
        ("order_items", "DQ13", "Product reference exists", "product_id", "products", "product_id", "CRITICAL", False),
        ("order_items", "DQ14", "Seller reference exists", "seller_id", "sellers", "seller_id", "CRITICAL", False),
        ("orders", "DQ15", "Customer reference exists", "customer_id", "customers", "customer_id", "CRITICAL", False),
        ("order_items", "DQ19", "Order item order reference exists", "order_id", "orders", "order_id", "CRITICAL", False),
        ("payments", "DQ20", "Payment order reference exists", "order_id", "orders", "order_id", "CRITICAL", False),
        ("reviews", "DQ21", "Review order reference exists", "order_id", "orders", "order_id", "CRITICAL", False),
        ("products", "DQ38", "Product category has an English translation when present",
         "product_category_name", "category_translation", "product_category_name", "WARN", True),
    ]


# ---------------------------------------------------------------------------
# main entry point
# ---------------------------------------------------------------------------

def run_pipeline(archive: str, output: str, file_format: str = "parquet",
                 force: bool = False, incremental: bool = True) -> dict:
    """Run RAW -> PROCESSED -> CURATED.

    * Idempotent: if the source archive is byte-identical to the last published run
      and the curated layer exists, the run is recorded as SKIPPED_NO_CHANGE and no
      data is rewritten (use ``force=True`` to reprocess anyway).
    * Incremental-safe: surrogate keys of previously published natural keys are kept
      stable; new members receive new keys; a per-table change summary is reported.
    * Fail-safe: curated tables are published atomically and only when no CRITICAL
      rule fails; otherwise the last-known-good curated layer stays in place.
    """
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    reports_dir = output / "reports"
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid.uuid4().hex[:8]
    started = datetime.now(timezone.utc)
    history = {"run_id": run_id, "started_at_utc": started.isoformat()}

    def finish(manifest: dict) -> dict:
        completed = datetime.now(timezone.utc)
        manifest["completed_at_utc"] = completed.isoformat()
        manifest["duration_seconds"] = round((completed - started).total_seconds(), 2)
        run_dir = output / "runs" / run_id
        _write_json(run_dir / "run_manifest.json", manifest)
        _write_json(output / "run_manifest.json", manifest)
        history.update({k: manifest.get(k) for k in manifest if k in {
            "status", "archive_sha256", "rule_count", "failed_rule_count",
            "critical_failed_rule_count", "high_failed_rule_count", "warn_failed_rule_count",
            "fact_sales_rows", "error"}})
        history["completed_at_utc"] = manifest["completed_at_utc"]
        history["duration_seconds"] = manifest["duration_seconds"]
        history["curated_published"] = bool(manifest.get("curated_published", False))
        append_run_history(reports_dir, history)
        return manifest

    try:
        archive_path = Path(archive)
        if not archive_path.exists():
            raise FileNotFoundError(f"Archive not found: {archive_path}")
        archive_sha = _sha256(archive_path)
        history["archive_sha256"] = archive_sha
        state = _read_json(output / STATE_FILE)
        curated_present = all(_table_file(output / "curated" / t) for t in CURATED_TABLES)

        if (not force and curated_present
                and state.get("last_published", {}).get("archive_sha256") == archive_sha):
            return finish({
                "run_id": run_id,
                "started_at_utc": started.isoformat(),
                "status": "SKIPPED_NO_CHANGE",
                "archive_sha256": archive_sha,
                "format": file_format,
                "curated_published": False,
                "curated_publish_allowed": False,
                "current_curated_run_id": state["last_published"]["run_id"],
                "note": "Source archive is identical to the last published run; nothing was rewritten. Use --force to reprocess.",
            })

        manifest = _process(archive_path, archive_sha, output, file_format, run_id,
                            started, incremental, state, history)
        return finish(manifest)
    except Exception as exc:  # recorded for monitoring, then re-raised
        finish({
            "run_id": run_id,
            "started_at_utc": started.isoformat(),
            "status": "FAILED_ERROR",
            "archive_sha256": history.get("archive_sha256"),
            "format": file_format,
            "curated_published": False,
            "curated_publish_allowed": False,
            "error": f"{type(exc).__name__}: {exc}",
            "note": "Run aborted; previously published curated data (if any) was left untouched.",
        })
        raise


def _process(archive_path: Path, archive_sha: str, output: Path, file_format: str,
             run_id: str, started: datetime, incremental: bool, state: dict,
             history: dict) -> dict:
    reports_dir = output / "reports"
    extracted = extract_archive(archive_path, output / "raw")
    missing = [filename for filename in ENTITIES.values() if filename not in extracted]
    if missing:
        raise ValueError(f"Required source files missing from archive: {missing}")

    profile_archive(extracted, reports_dir / "profiling")
    raw_rows: dict[str, int] = {}
    processed_rows: dict[str, int] = {}
    source_frames: dict[str, pd.DataFrame] = {}
    for entity, filename in ENTITIES.items():
        raw = read_csv(extracted[filename])
        raw_rows[entity] = int(len(raw))
        source_frames[entity] = clean_entity(entity, raw)
        written = _write_entity(source_frames[entity], output / "processed" / entity, file_format)
        processed_rows[entity] = _count_rows(written)

    dq = DataQualityEngine(run_id)
    rejects: list[pd.DataFrame] = []
    clean = {key: value.copy() for key, value in source_frames.items()}

    # Rules run sequentially so rejects are disjoint within each entity and every
    # rejected row has a clear first-failure reason.
    for entity, rule_id, name, fn, severity in _row_rules():
        _evaluate_filter(dq, clean, rejects, entity, rule_id, name, fn(clean[entity]), severity)
    for child, rule_id, name, child_col, parent, parent_col, severity, optional in _reference_rules():
        check = optional_foreign_key if optional else foreign_key_exists
        mask = check(clean[child], child_col, clean[parent], parent_col)
        _evaluate_filter(dq, clean, rejects, child, rule_id, name, mask, severity)

    # Previous curated layer: source of stable surrogate keys and change detection.
    previous_curated = {}
    if incremental:
        for table in CURATED_TABLES:
            frame = _read_table(output / "curated" / table)
            if frame is not None:
                previous_curated[table] = frame
    previous_keys = {
        dim: previous_curated[dim][[nk, sk]]
        for dim, (nk, sk) in DIMENSION_KEYS.items()
        if dim in previous_curated and {nk, sk} <= set(previous_curated[dim].columns)
    }

    dims = build_dimensions(clean, previous_keys)
    fact = build_fact_sales(clean, dims)

    # The joins must preserve the declared fact grain; fail loudly if they multiply/drop rows.
    expected_fact_rows = len(clean["order_items"])
    if len(fact) != expected_fact_rows:
        raise RuntimeError(
            f"Fact row conservation failed: expected {expected_fact_rows}, got {len(fact)}"
        )

    fk_checks = {
        "product_key": dims["dim_product"]["product_key"],
        "customer_key": dims["dim_customer"]["customer_key"],
        "store_key": dims["dim_store"]["store_key"],
        "date_key": dims["dim_date"]["date_key"],
    }
    valid_fk = pd.Series(True, index=fact.index)
    for fact_col, dimension_keys in fk_checks.items():
        valid_fk &= fact[fact_col].notna() & fact[fact_col].isin(dimension_keys)
    frames = {"fact_sales": fact}
    _evaluate_filter(dq, frames, rejects, "fact_sales", "DQ16",
                     "All fact dimension keys resolve", valid_fk, "CRITICAL")
    _evaluate_filter(dq, frames, rejects, "fact_sales", "DQ26",
                     "Fact grain is unique by order and item",
                     unique_by(frames["fact_sales"], ["order_id", "order_item_id"]), "CRITICAL")
    fact = frames["fact_sales"]
    for dim_name, (_, surrogate_key) in DIMENSION_KEYS.items():
        if not dims[dim_name][surrogate_key].is_unique:
            raise RuntimeError(f"{dim_name}.{surrogate_key} is not unique")

    curated_tables = {**dims, "fact_sales": fact}
    critical_failed = dq.has_critical_failures()
    publish_allowed = not critical_failed and not fact.empty
    published_files: dict[str, Path] = {}
    if publish_allowed:
        published_files = _publish_curated(curated_tables, output / "curated", file_format, run_id)

    # Quarantine: latest copy + immutable per-run copy.
    quarantine = pd.concat(rejects, ignore_index=True, sort=False) if rejects else pd.DataFrame(
        columns=["dq_run_id", "dq_entity", "dq_rule_id", "dq_rule_name",
                 "dq_failure_reason", "dq_severity", "dq_action"])
    quarantine_path = output / "quarantine" / "rejected_records.csv"
    quarantine_path.parent.mkdir(parents=True, exist_ok=True)
    quarantine.to_csv(quarantine_path, index=False)
    run_dir = output / "runs" / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    quarantine.to_csv(run_dir / "rejected_records.csv", index=False)

    results = dq.results_frame()
    reports_dir.mkdir(parents=True, exist_ok=True)
    quality_path = reports_dir / "quality_results.csv"
    results.to_csv(quality_path, index=False)
    results.to_csv(output / "quality_results.csv", index=False)  # compatibility copy
    results.to_csv(run_dir / "quality_results.csv", index=False)

    # ---------------- cross-layer reconciliation ----------------
    def action_count(entity: str, action: str) -> int:
        if quarantine.empty:
            return 0
        return int(((quarantine["dq_entity"] == entity) & (quarantine["dq_action"] == action)).sum())

    layer_rows = []
    for entity in ENTITIES:
        rejected = action_count(entity, "REJECTED")
        validated = int(len(clean[entity]))
        layer_rows.append({
            "entity": entity,
            "raw_rows": raw_rows[entity],
            "processed_rows": processed_rows[entity],
            "rejected_rows": rejected,
            "flagged_rows": action_count(entity, "FLAGGED"),
            "validated_rows": validated,
            "raw_equals_processed": raw_rows[entity] == processed_rows[entity],
            "processed_equals_validated_plus_rejected": processed_rows[entity] == validated + rejected,
        })
    curated_source = {"dim_product": "products", "dim_customer": "customers",
                      "dim_store": "sellers", "fact_sales": "order_items"}
    curated_rows = {}
    curated_checks = []
    for table, frame in curated_tables.items():
        rows_on_disk = _count_rows(published_files[table]) if table in published_files else None
        curated_rows[table] = int(len(frame))
        entry = {"table": table, "rows_built": int(len(frame)), "rows_on_disk": rows_on_disk}
        if table in curated_source:
            expected = len(clean[curated_source[table]])
            if table == "fact_sales":
                expected -= action_count("fact_sales", "REJECTED")
            entry["expected_rows_from_validated_source"] = int(expected)
            entry["matches_source"] = int(len(frame)) == int(expected)
        if rows_on_disk is not None:
            entry["disk_matches_memory"] = rows_on_disk == int(len(frame))
        curated_checks.append(entry)
    layer_ok = all(r["raw_equals_processed"] and r["processed_equals_validated_plus_rejected"]
                   for r in layer_rows) and all(
        c.get("matches_source", True) and c.get("disk_matches_memory", True) for c in curated_checks)

    source_items = raw_rows["order_items"]
    item_source_rejected = source_items - len(clean["order_items"])
    fact_rule_rejected = expected_fact_rows - len(fact)
    row_accounted = item_source_rejected + fact_rule_rejected + len(fact)
    reconciliation = {
        "run_id": run_id,
        "fact_grain": "one row per order_id + order_item_id",
        "source_order_item_rows": int(source_items),
        "order_items_after_source_validation": int(len(clean["order_items"])),
        "order_item_rows_rejected_before_fact": int(item_source_rejected),
        "fact_rows_before_fact_quality": int(expected_fact_rows),
        "fact_rows_rejected_by_fact_quality": int(fact_rule_rejected),
        "curated_fact_sales_rows": int(len(fact)) if publish_allowed else 0,
        "source_rows_accounted_for": int(row_accounted),
        "row_count_reconciles": bool(row_accounted == source_items),
        "curated_publish_allowed": bool(publish_allowed),
        "layer_reconciliation_passed": bool(layer_ok),
        "layer_reconciliation": layer_rows,
        "curated_reconciliation": curated_checks,
        "note": "Raw rows are counted from the extracted CSVs, processed and curated rows are re-read from the written files. FLAGGED (WARN) rows stay in the flow; only REJECTED rows are removed.",
        "revenue_reconciliation": _revenue_reconciliation(clean["order_items"], clean["payments"]),
    }
    _write_json(reports_dir / "reconciliation.json", reconciliation)
    _write_json(output / "reconciliation.json", reconciliation)
    pd.DataFrame(layer_rows).to_csv(reports_dir / "layer_reconciliation.csv", index=False)

    # ---------------- change detection & drift monitoring ----------------
    change_summary = {
        table: _change_summary(previous_curated.get(table), frame, CURATED_NATURAL_KEYS[table])
        for table, frame in curated_tables.items()
    }
    drift = detect_drift(reports_dir, curated_rows, results)
    drift["run_id"] = run_id
    _write_json(reports_dir / "quality_drift.json", drift)
    _write_json(run_dir / "quality_drift.json", drift)
    append_quality_history(reports_dir, results)

    summary = dq.summary()
    if critical_failed or fact.empty:
        status = "FAILED_QUALITY"
    elif summary["high_failed_rule_count"]:
        status = "SUCCESS_WITH_WARNINGS"
    else:
        status = "SUCCESS"
    if publish_allowed and not layer_ok:
        status = "SUCCESS_WITH_WARNINGS"

    content_hashes = {t: _content_hash(f) for t, f in curated_tables.items()} if publish_allowed else {}
    if publish_allowed:
        _write_json(output / STATE_FILE, {"last_published": {
            "run_id": run_id, "archive_sha256": archive_sha, "format": file_format,
            "published_at_utc": datetime.now(timezone.utc).isoformat(),
            "curated_content_sha256": content_hashes}})

    history.update({
        f"{t}_rows": curated_rows[t] for t in curated_rows
    })
    history.update({
        "quarantined_rows": int((quarantine["dq_action"] == "REJECTED").sum()) if not quarantine.empty else 0,
        "flagged_rows": int((quarantine["dq_action"] == "FLAGGED").sum()) if not quarantine.empty else 0,
        "drift_alert_count": len(drift["alerts"]),
        "layer_reconciliation_passed": layer_ok,
    })

    return {
        "run_id": run_id,
        "started_at_utc": started.isoformat(),
        "status": status,
        "archive_sha256": archive_sha,
        "format": file_format,
        "entities": list(source_frames.keys()),
        **summary,
        "quality_failed_rules": summary["failed_rule_count"],
        "fact_sales_rows": int(len(fact)) if publish_allowed else 0,
        "curated_publish_allowed": bool(publish_allowed),
        "curated_published": bool(publish_allowed),
        "curated_is_last_known_good": (not publish_allowed) and bool(previous_curated),
        "curated_row_counts": curated_rows,
        "curated_content_sha256": content_hashes,
        "change_summary": change_summary,
        "layer_reconciliation_passed": bool(layer_ok),
        "drift_alerts": drift["alerts"],
        "quality_report": (reports_dir / "quality_results.csv").relative_to(output).as_posix(),
        "quarantine_report": quarantine_path.relative_to(output).as_posix(),
        "reconciliation_report": (reports_dir / "reconciliation.json").relative_to(output).as_posix(),
        "drift_report": (reports_dir / "quality_drift.json").relative_to(output).as_posix(),
    }
