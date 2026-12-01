"""Idempotency, incremental processing, failure handling, quarantine and drift tests."""
import copy
import json
import zipfile
from io import StringIO
from pathlib import Path

import pandas as pd
import pytest

from retail_dwh.pipeline import run_pipeline
from retail_dwh.quality import DataQualityEngine, not_null
from retail_dwh.transform import assign_surrogate_keys

BASE = {
    "olist_customers_dataset.csv": [
        {"customer_id": "c1", "customer_unique_id": "u1", "customer_zip_code_prefix": 1, "customer_city": "x", "customer_state": "SP"},
        {"customer_id": "c2", "customer_unique_id": "u2", "customer_zip_code_prefix": 2, "customer_city": "y", "customer_state": "RJ"},
    ],
    "olist_geolocation_dataset.csv": [
        {"geolocation_zip_code_prefix": 1, "geolocation_lat": -23.5, "geolocation_lng": -46.6, "geolocation_city": "x", "geolocation_state": "SP"},
    ],
    "olist_order_items_dataset.csv": [
        {"order_id": "o1", "order_item_id": 1, "product_id": "p1", "seller_id": "s1", "shipping_limit_date": "2018-01-02 00:00:00", "price": 10.0, "freight_value": 2.0},
        {"order_id": "o2", "order_item_id": 1, "product_id": "p2", "seller_id": "s1", "shipping_limit_date": "2018-01-03 00:00:00", "price": 20.0, "freight_value": 3.0},
    ],
    "olist_order_payments_dataset.csv": [
        {"order_id": "o1", "payment_sequential": 1, "payment_type": "credit_card", "payment_installments": 1, "payment_value": 12.0},
        {"order_id": "o2", "payment_sequential": 1, "payment_type": "boleto", "payment_installments": 1, "payment_value": 23.0},
    ],
    "olist_order_reviews_dataset.csv": [
        {"review_id": "r1", "order_id": "o1", "review_score": 5, "review_comment_title": None, "review_comment_message": None, "review_creation_date": "2018-01-03 00:00:00", "review_answer_timestamp": "2018-01-04 00:00:00"},
    ],
    "olist_orders_dataset.csv": [
        {"order_id": "o1", "customer_id": "c1", "order_status": "delivered", "order_purchase_timestamp": "2018-01-01 10:00:00", "order_approved_at": "2018-01-01 11:00:00", "order_delivered_carrier_date": "2018-01-02 00:00:00", "order_delivered_customer_date": "2018-01-03 00:00:00", "order_estimated_delivery_date": "2018-01-05 00:00:00"},
        {"order_id": "o2", "customer_id": "c2", "order_status": "delivered", "order_purchase_timestamp": "2018-01-02 10:00:00", "order_approved_at": "2018-01-02 11:00:00", "order_delivered_carrier_date": "2018-01-03 00:00:00", "order_delivered_customer_date": "2018-01-04 00:00:00", "order_estimated_delivery_date": "2018-01-06 00:00:00"},
    ],
    "olist_products_dataset.csv": [
        {"product_id": "p1", "product_category_name": "cat", "product_name_lenght": 10, "product_description_lenght": 20, "product_photos_qty": 1, "product_weight_g": 100, "product_length_cm": 10, "product_height_cm": 10, "product_width_cm": 10},
        {"product_id": "p2", "product_category_name": "cat", "product_name_lenght": 11, "product_description_lenght": 21, "product_photos_qty": 2, "product_weight_g": 200, "product_length_cm": 20, "product_height_cm": 20, "product_width_cm": 20},
    ],
    "olist_sellers_dataset.csv": [
        {"seller_id": "s1", "seller_zip_code_prefix": 2, "seller_city": "y", "seller_state": "SP"},
    ],
    "product_category_name_translation.csv": [
        {"product_category_name": "cat", "product_category_name_english": "category"},
    ],
}

ITEMS = "olist_order_items_dataset.csv"
ORDERS = "olist_orders_dataset.csv"
PRODUCTS = "olist_products_dataset.csv"


def write_archive(path: Path, tables: dict, skip: str | None = None) -> Path:
    with zipfile.ZipFile(path, "w") as zf:
        for name, rows in tables.items():
            if name == skip:
                continue
            buffer = StringIO()
            pd.DataFrame(rows).to_csv(buffer, index=False)
            zf.writestr(name, buffer.getvalue())
    return path


def tables(**changes):
    data = copy.deepcopy(BASE)
    for key, rows in changes.items():
        data[key] = rows
    return data


def curated(output: Path, table: str) -> pd.DataFrame:
    return pd.read_csv(output / "curated" / table / "data.csv")


# ---------------------------------------------------------------- idempotency

def test_unchanged_source_rerun_is_skipped_and_does_not_rewrite(tmp_path):
    archive = write_archive(tmp_path / "a.zip", tables())
    out = tmp_path / "lake"
    first = run_pipeline(str(archive), str(out), "csv")
    fact_file = out / "curated" / "fact_sales" / "data.csv"
    mtime = fact_file.stat().st_mtime_ns

    second = run_pipeline(str(archive), str(out), "csv")

    assert first["status"] == "SUCCESS"
    assert second["status"] == "SKIPPED_NO_CHANGE"
    assert fact_file.stat().st_mtime_ns == mtime
    history = pd.read_csv(out / "reports" / "run_history.csv")
    assert history["status"].tolist() == ["SUCCESS", "SKIPPED_NO_CHANGE"]


def test_forced_rerun_produces_identical_curated_content(tmp_path):
    archive = write_archive(tmp_path / "a.zip", tables())
    out = tmp_path / "lake"
    first = run_pipeline(str(archive), str(out), "csv")
    second = run_pipeline(str(archive), str(out), "csv", force=True)

    assert first["curated_content_sha256"] == second["curated_content_sha256"]
    assert len(curated(out, "fact_sales")) == 2  # no duplicates after rerun
    assert all(c["inserted"] == 0 and c["removed"] == 0 and c["updated"] == 0
               for c in second["change_summary"].values())


# ---------------------------------------------------------------- incremental

def test_incremental_load_keeps_existing_surrogate_keys_and_adds_new(tmp_path):
    out = tmp_path / "lake"
    run_pipeline(str(write_archive(tmp_path / "v1.zip", tables())), str(out), "csv")
    before = curated(out, "dim_product").set_index("product_id")["product_key"].to_dict()

    # v2: new product p0 listed FIRST (would get key 1 with positional keys), new order o3,
    # and an updated attribute on existing product p2.
    v2 = tables()
    v2[PRODUCTS] = [dict(BASE[PRODUCTS][0], product_id="p0")] + copy.deepcopy(BASE[PRODUCTS])
    v2[PRODUCTS][2]["product_weight_g"] = 999
    v2[ORDERS] = BASE[ORDERS] + [dict(BASE[ORDERS][0], order_id="o3")]
    v2[ITEMS] = BASE[ITEMS] + [dict(BASE[ITEMS][0], order_id="o3", product_id="p0")]
    manifest = run_pipeline(str(write_archive(tmp_path / "v2.zip", v2)), str(out), "csv")

    after = curated(out, "dim_product").set_index("product_id")["product_key"].to_dict()
    assert after["p1"] == before["p1"] and after["p2"] == before["p2"]
    assert after["p0"] == max(before.values()) + 1
    assert manifest["change_summary"]["dim_product"] == {"inserted": 1, "updated": 1, "unchanged": 1, "removed": 0}
    assert manifest["change_summary"]["fact_sales"]["inserted"] == 1
    fact = curated(out, "fact_sales")
    assert fact.loc[fact.order_id == "o3", "product_key"].item() == after["p0"]


def test_full_refresh_reassigns_keys_positionally(tmp_path):
    keys = assign_surrogate_keys(pd.DataFrame({"id": ["b", "a"]}), "id", "k")
    assert keys["k"].tolist() == [1, 2]
    previous = pd.DataFrame({"id": ["a", "gone"], "k": [7, 9]})
    keys = assign_surrogate_keys(pd.DataFrame({"id": ["b", "a"]}), "id", "k", previous)
    assert keys.set_index("id")["k"].to_dict() == {"a": 7, "b": 10}  # 9 is never reused


# ---------------------------------------------------------------- failure handling

def test_failed_quality_rerun_keeps_last_known_good_curated(tmp_path):
    out = tmp_path / "lake"
    good = run_pipeline(str(write_archive(tmp_path / "good.zip", tables())), str(out), "csv")
    bad_items = copy.deepcopy(BASE[ITEMS])
    bad_items[0]["product_id"] = "missing"  # CRITICAL DQ13 failure
    bad = run_pipeline(str(write_archive(tmp_path / "bad.zip", tables(**{ITEMS: bad_items}))), str(out), "csv")

    assert bad["status"] == "FAILED_QUALITY"
    assert bad["curated_published"] is False
    assert bad["curated_is_last_known_good"] is True
    assert len(curated(out, "fact_sales")) == 2  # still the good run's data
    state = json.loads((out / "state" / "pipeline_state.json").read_text())
    assert state["last_published"]["run_id"] == good["run_id"]


def test_missing_source_file_aborts_and_records_failure(tmp_path):
    out = tmp_path / "lake"
    run_pipeline(str(write_archive(tmp_path / "good.zip", tables())), str(out), "csv")
    broken = write_archive(tmp_path / "broken.zip", tables(), skip=PRODUCTS)

    with pytest.raises(ValueError, match="missing"):
        run_pipeline(str(broken), str(out), "csv")

    manifest = json.loads((out / "run_manifest.json").read_text())
    assert manifest["status"] == "FAILED_ERROR"
    assert "olist_products_dataset.csv" in manifest["error"]
    assert len(curated(out, "fact_sales")) == 2
    history = pd.read_csv(out / "reports" / "run_history.csv")
    assert history["status"].iloc[-1] == "FAILED_ERROR"


def test_missing_archive_is_recorded_as_failed_error(tmp_path):
    with pytest.raises(FileNotFoundError):
        run_pipeline(str(tmp_path / "nope.zip"), str(tmp_path / "lake"), "csv")
    manifest = json.loads((tmp_path / "lake" / "run_manifest.json").read_text())
    assert manifest["status"] == "FAILED_ERROR"


def test_curated_publish_is_atomic_when_a_write_fails(tmp_path, monkeypatch):
    out = tmp_path / "lake"
    run_pipeline(str(write_archive(tmp_path / "good.zip", tables())), str(out), "csv")
    from retail_dwh.lake import Lake
    real_write = Lake.write_frame

    def flaky(self, frame, zone, rel_stem, fmt):
        if zone == "curated" and "fact_sales" in rel_stem:
            raise OSError("disk full (simulated)")
        return real_write(self, frame, zone, rel_stem, fmt)

    monkeypatch.setattr(Lake, "write_frame", flaky)
    v2 = tables()
    v2[PRODUCTS][1]["product_weight_g"] = 555
    with pytest.raises(OSError):
        run_pipeline(str(write_archive(tmp_path / "v2.zip", v2)), str(out), "csv")

    dim_product = curated(out, "dim_product")
    assert 555 not in dim_product["product_weight_g"].tolist()  # no partial publication
    assert not list((out / "curated").glob("_staging_*"))


# ---------------------------------------------------------------- quarantine & reconciliation

def test_high_failure_quarantines_rows_and_they_never_reach_curated(tmp_path):
    out = tmp_path / "lake"
    items = copy.deepcopy(BASE[ITEMS])
    items[1]["price"] = -5  # HIGH DQ04
    manifest = run_pipeline(str(write_archive(tmp_path / "a.zip", tables(**{ITEMS: items}))), str(out), "csv")

    assert manifest["status"] == "SUCCESS_WITH_WARNINGS"
    quarantine = pd.read_csv(out / "quarantine" / "rejected_records.csv")
    rejected = quarantine[quarantine.dq_action == "REJECTED"]
    assert rejected[["order_id", "dq_rule_id"]].values.tolist() == [["o2", "DQ04"]]
    assert "o2" not in set(curated(out, "fact_sales")["order_id"])
    recon = json.loads((out / "reports" / "reconciliation.json").read_text())
    assert recon["layer_reconciliation_passed"] is True
    row = next(r for r in recon["layer_reconciliation"] if r["entity"] == "order_items")
    assert (row["raw_rows"], row["rejected_rows"], row["validated_rows"]) == (2, 1, 1)
    assert (out / "runs" / manifest["run_id"] / "rejected_records.csv").exists()


def test_warn_rule_flags_but_keeps_rows(tmp_path):
    out = tmp_path / "lake"
    orders = copy.deepcopy(BASE[ORDERS])
    orders[0]["order_delivered_carrier_date"] = "2017-12-31 00:00:00"  # WARN DQ32
    manifest = run_pipeline(str(write_archive(tmp_path / "a.zip", tables(**{ORDERS: orders}))), str(out), "csv")

    assert manifest["status"] == "SUCCESS"
    assert manifest["warn_failed_rule_count"] == 1
    quarantine = pd.read_csv(out / "quarantine" / "rejected_records.csv")
    assert quarantine[["order_id", "dq_action"]].values.tolist() == [["o1", "FLAGGED"]]
    assert "o1" in set(curated(out, "fact_sales")["order_id"])


def test_unknown_severity_is_rejected():
    df = pd.DataFrame({"id": [1]})
    with pytest.raises(ValueError):
        DataQualityEngine("r").evaluate(df, "x", "DQ", "n", not_null(df, "id"), "MEDIUM")


# ---------------------------------------------------------------- drift monitoring

def test_drift_monitor_alerts_on_row_count_drop_and_new_rule_failure(tmp_path):
    out = tmp_path / "lake"
    run_pipeline(str(write_archive(tmp_path / "v1.zip", tables())), str(out), "csv")
    v2 = tables()
    v2[ITEMS] = BASE[ITEMS][:1]  # fact drops 50%
    v2["olist_geolocation_dataset.csv"] = [dict(BASE["olist_geolocation_dataset.csv"][0], geolocation_lat=40.0)]
    manifest = run_pipeline(str(write_archive(tmp_path / "v2.zip", v2)), str(out), "csv")

    alerts = " | ".join(manifest["drift_alerts"])
    assert "fact_sales: row count changed -50.00%" in alerts
    assert "DQ37" in alerts and "newly failing" in alerts
    drift = json.loads((out / "reports" / "quality_drift.json").read_text())
    assert drift["baseline_run_id"] is not None
