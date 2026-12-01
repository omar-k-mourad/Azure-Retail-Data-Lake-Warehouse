from __future__ import annotations

from datetime import datetime, timezone
import hashlib
from io import BytesIO
import uuid

import pandas as pd

from .config import ENTITIES
from .lake import Lake
from .monitoring import (
    append_quality_history,
    append_run_history,
    detect_drift,
)
from .profiling import entity_name, profile_frames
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
STATE_FILE = "state/pipeline_state.json"  # audit zone
LATEST_MANIFEST = "latest/run_manifest.json"  # audit zone; read by Data Factory


# ---------------------------------------------------------------------------
# helpers (all I/O goes through the Lake: a local folder or ADLS Gen2)
# ---------------------------------------------------------------------------

def _table_file(lake: Lake, zone: str, table: str) -> str | None:
    for suffix in ("parquet", "csv"):
        rel = f"{table}/data.{suffix}"
        if lake.exists(zone, rel):
            return rel
    return None


def _read_table(lake: Lake, zone: str, table: str) -> pd.DataFrame | None:
    rel = _table_file(lake, zone, table)
    return None if rel is None else lake.read_frame(zone, rel)


def _content_hash(frame: pd.DataFrame) -> str:
    """Order-sensitive content hash of a table's values (format independent)."""
    hashed = pd.util.hash_pandas_object(frame.astype(str), index=False).values
    return hashlib.sha256(hashed.tobytes()).hexdigest()


def _write_entity(lake: Lake, frame: pd.DataFrame, entity: str, file_format: str) -> str:
    # Remove a stale file in the other format so readers never pick up old data.
    for stale in lake.glob("processed", f"{entity}/data.*"):
        if stale != f"{entity}/data.{file_format}":
            lake.remove("processed", stale)
    return lake.write_frame(frame, "processed", f"{entity}/data", file_format)


def _publish_curated(lake: Lake, tables: dict[str, pd.DataFrame],
                     file_format: str, run_id: str) -> dict[str, str]:
    """Write all curated tables to a staging folder, then promote them.

    If writing any table fails, the staging folder is discarded and the previously
    published curated layer is left untouched (no partially published star schema).
    Promotion overwrites one file per table (each overwrite is atomic in ADLS and on
    disk), so readers never see a half-written file.
    """
    staging = f"_staging_{run_id}"
    lake.remove("curated", staging, recursive=True)
    try:
        for name, frame in tables.items():
            lake.write_frame(frame, "curated", f"{staging}/{name}/data", file_format)
    except Exception:
        lake.remove("curated", staging, recursive=True)
        raise
    published = {}
    for name in tables:
        target = f"{name}/data.{file_format}"
        lake.copy("curated", f"{staging}/{target}", target)
        for stale in lake.glob("curated", f"{name}/data.*"):
            if stale != target:
                lake.remove("curated", stale)
        published[name] = target
    lake.remove("curated", staging, recursive=True)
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
# main entry points
# ---------------------------------------------------------------------------

def run_pipeline(archive: str, output: str, file_format: str = "parquet",
                 force: bool = False, incremental: bool = True) -> dict:
    """Run on a local archive into a local lake folder (development and tests)."""
    from .sources import ZipSource
    return run(ZipSource(archive), Lake.local(output), file_format, force, incremental)


def run(source, lake: Lake, file_format: str = "parquet",
        force: bool = False, incremental: bool = True) -> dict:
    """Run RAW -> PROCESSED -> CURATED from ``source`` into ``lake``.

    * Idempotent: if the source is byte-identical to the last published run and the
      curated layer exists, the run is recorded as SKIPPED_NO_CHANGE and no data is
      rewritten (use ``force=True`` to reprocess anyway).
    * Incremental-safe: surrogate keys of previously published natural keys are kept
      stable; new members receive new keys; a per-table change summary is reported.
    * Fail-safe: curated tables are published only when no CRITICAL rule fails;
      otherwise the last-known-good curated layer stays in place.
    """
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid.uuid4().hex[:8]
    started = datetime.now(timezone.utc)
    history = {"run_id": run_id, "started_at_utc": started.isoformat()}

    def finish(manifest: dict) -> dict:
        completed = datetime.now(timezone.utc)
        manifest["completed_at_utc"] = completed.isoformat()
        manifest["duration_seconds"] = round((completed - started).total_seconds(), 2)
        manifest["source"] = source.description
        manifest["lake"] = lake.description
        lake.write_json("audit", f"runs/{run_id}/run_manifest.json", manifest)
        lake.write_json("audit", "run_manifest.json", manifest)
        lake.write_json("audit", LATEST_MANIFEST, manifest)
        history.update({k: manifest.get(k) for k in manifest if k in {
            "status", "archive_sha256", "rule_count", "failed_rule_count",
            "critical_failed_rule_count", "high_failed_rule_count", "warn_failed_rule_count",
            "fact_sales_rows", "error"}})
        history["completed_at_utc"] = manifest["completed_at_utc"]
        history["duration_seconds"] = manifest["duration_seconds"]
        history["curated_published"] = bool(manifest.get("curated_published", False))
        append_run_history(lake, history)
        return manifest

    try:
        # "archive_sha256" keeps its historical name: it is the source fingerprint
        # (the archive's SHA-256, or a SHA-256 over the raw-zone files).
        source_sha = source.fingerprint()
        history["archive_sha256"] = source_sha
        state = lake.read_json("audit", STATE_FILE)
        curated_present = all(_table_file(lake, "curated", t) for t in CURATED_TABLES)

        if (not force and curated_present
                and state.get("last_published", {}).get("archive_sha256") == source_sha):
            return finish({
                "run_id": run_id,
                "started_at_utc": started.isoformat(),
                "status": "SKIPPED_NO_CHANGE",
                "archive_sha256": source_sha,
                "format": file_format,
                "curated_published": False,
                "curated_publish_allowed": False,
                "current_curated_run_id": state["last_published"]["run_id"],
                "note": "Source is identical to the last published run; nothing was rewritten. Use --force to reprocess.",
            })

        manifest = _process(source, source_sha, lake, file_format, run_id,
                            started, incremental, history)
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


def _process(source, source_sha: str, lake: Lake, file_format: str,
             run_id: str, started: datetime, incremental: bool, history: dict) -> dict:
    files = source.read_files()
    missing = [filename for filename in ENTITIES.values() if filename not in files]
    if missing:
        raise ValueError(f"Required source files missing from {source.description}: {missing}")

    if source.lands_in_raw:  # a local archive lands in raw; the cloud raw zone is never written
        for filename, data in files.items():
            lake.write_bytes("raw", f"{entity_name(filename)}/{filename}", data)
    raw_frames = {name: pd.read_csv(BytesIO(data), low_memory=False) for name, data in files.items()}
    profile_summary, profiles = profile_frames(raw_frames)
    for entity, profile in profiles.items():
        lake.write_json("audit", f"reports/profiling/{entity}_profile.json", profile)
    lake.write_csv(profile_summary, "audit", "reports/profiling/profile_summary.csv")

    raw_rows: dict[str, int] = {}
    processed_rows: dict[str, int] = {}
    source_frames: dict[str, pd.DataFrame] = {}
    for entity, filename in ENTITIES.items():
        raw = raw_frames[filename]
        raw_rows[entity] = int(len(raw))
        source_frames[entity] = clean_entity(entity, raw)
        written = _write_entity(lake, source_frames[entity], entity, file_format)
        processed_rows[entity] = lake.count_rows("processed", written)
    del raw_frames, files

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
            frame = _read_table(lake, "curated", table)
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
    published_files: dict[str, str] = {}
    if publish_allowed:
        published_files = _publish_curated(lake, curated_tables, file_format, run_id)

    # Quarantine: latest copy + immutable per-run copy.
    quarantine = pd.concat(rejects, ignore_index=True, sort=False) if rejects else pd.DataFrame(
        columns=["dq_run_id", "dq_entity", "dq_rule_id", "dq_rule_name",
                 "dq_failure_reason", "dq_severity", "dq_action"])
    quarantine_rel = "quarantine/rejected_records.csv"
    run_dir = f"runs/{run_id}"
    lake.write_csv(quarantine, "audit", quarantine_rel)
    lake.write_csv(quarantine, "audit", f"{run_dir}/rejected_records.csv")

    results = dq.results_frame()
    lake.write_csv(results, "audit", "reports/quality_results.csv")
    lake.write_csv(results, "audit", "quality_results.csv")  # compatibility copy
    lake.write_csv(results, "audit", f"{run_dir}/quality_results.csv")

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
        rows_on_disk = (lake.count_rows("curated", published_files[table])
                        if table in published_files else None)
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
    lake.write_json("audit", "reports/reconciliation.json", reconciliation)
    lake.write_json("audit", "reconciliation.json", reconciliation)
    lake.write_csv(pd.DataFrame(layer_rows), "audit", "reports/layer_reconciliation.csv")

    # ---------------- change detection & drift monitoring ----------------
    change_summary = {
        table: _change_summary(previous_curated.get(table), frame, CURATED_NATURAL_KEYS[table])
        for table, frame in curated_tables.items()
    }
    drift = detect_drift(lake, curated_rows, results)
    drift["run_id"] = run_id
    lake.write_json("audit", "reports/quality_drift.json", drift)
    lake.write_json("audit", f"{run_dir}/quality_drift.json", drift)
    append_quality_history(lake, results)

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
        lake.write_json("audit", STATE_FILE, {"last_published": {
            "run_id": run_id, "archive_sha256": source_sha, "format": file_format,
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
        "archive_sha256": source_sha,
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
        "quality_report": "reports/quality_results.csv",
        "quarantine_report": quarantine_rel,
        "reconciliation_report": "reports/reconciliation.json",
        "drift_report": "reports/quality_drift.json",
    }
