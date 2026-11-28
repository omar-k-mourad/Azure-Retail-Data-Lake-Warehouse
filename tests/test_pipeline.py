import zipfile
from pathlib import Path

import pandas as pd

from retail_dwh.pipeline import run_pipeline


def _write_csv(zf, name, rows):
    from io import StringIO
    frame = pd.DataFrame(rows)
    buffer = StringIO()
    frame.to_csv(buffer, index=False)
    zf.writestr(name, buffer.getvalue())


def make_archive(path: Path, orphan_product: bool = False):
    with zipfile.ZipFile(path, "w") as zf:
        _write_csv(zf, "olist_customers_dataset.csv", [{
            "customer_id": "c1", "customer_unique_id": "u1", "customer_zip_code_prefix": 1,
            "customer_city": "x", "customer_state": "SP"
        }])
        _write_csv(zf, "olist_geolocation_dataset.csv", [{
            "geolocation_zip_code_prefix": 1, "geolocation_lat": -23.5,
            "geolocation_lng": -46.6, "geolocation_city": "x", "geolocation_state": "SP"
        }])
        _write_csv(zf, "olist_order_items_dataset.csv", [{
            "order_id": "o1", "order_item_id": 1, "product_id": "missing" if orphan_product else "p1",
            "seller_id": "s1", "shipping_limit_date": "2018-01-02 00:00:00",
            "price": 10.0, "freight_value": 2.0
        }])
        _write_csv(zf, "olist_order_payments_dataset.csv", [{
            "order_id": "o1", "payment_sequential": 1, "payment_type": "credit_card",
            "payment_installments": 1, "payment_value": 12.0
        }])
        _write_csv(zf, "olist_order_reviews_dataset.csv", [{
            "review_id": "r1", "order_id": "o1", "review_score": 5,
            "review_comment_title": None, "review_comment_message": None,
            "review_creation_date": "2018-01-03 00:00:00", "review_answer_timestamp": "2018-01-04 00:00:00"
        }])
        _write_csv(zf, "olist_orders_dataset.csv", [{
            "order_id": "o1", "customer_id": "c1", "order_status": "delivered",
            "order_purchase_timestamp": "2018-01-01 10:00:00", "order_approved_at": "2018-01-01 11:00:00",
            "order_delivered_carrier_date": "2018-01-02 00:00:00",
            "order_delivered_customer_date": "2018-01-03 00:00:00",
            "order_estimated_delivery_date": "2018-01-05 00:00:00"
        }])
        _write_csv(zf, "olist_products_dataset.csv", [{
            "product_id": "p1", "product_category_name": "cat", "product_name_lenght": 10,
            "product_description_lenght": 20, "product_photos_qty": 1,
            "product_weight_g": 100, "product_length_cm": 10,
            "product_height_cm": 10, "product_width_cm": 10
        }])
        _write_csv(zf, "olist_sellers_dataset.csv", [{
            "seller_id": "s1", "seller_zip_code_prefix": 2, "seller_city": "y", "seller_state": "SP"
        }])
        _write_csv(zf, "product_category_name_translation.csv", [{
            "product_category_name": "cat", "product_category_name_english": "category"
        }])


def test_pipeline_blocks_curated_publish_on_critical_failure(tmp_path):
    archive = tmp_path / "bad.zip"
    make_archive(archive, orphan_product=True)
    output = tmp_path / "out"

    manifest = run_pipeline(str(archive), str(output), "csv")

    assert manifest["status"] == "FAILED_QUALITY"
    assert manifest["curated_publish_allowed"] is False
    assert not (output / "curated" / "fact_sales" / "data.csv").exists()
    quality = pd.read_csv(output / "reports" / "quality_results.csv")
    assert "DQ13" in set(quality.loc[quality.status == "FAIL", "rule_id"])
    quarantine = pd.read_csv(output / "quarantine" / "rejected_records.csv")
    assert "dq_rule_id" in quarantine.columns
    assert "DQ13" in set(quarantine["dq_rule_id"])


def test_pipeline_publishes_when_critical_rules_pass(tmp_path):
    archive = tmp_path / "good.zip"
    make_archive(archive)
    output = tmp_path / "out"

    manifest = run_pipeline(str(archive), str(output), "csv")

    assert manifest["status"] == "SUCCESS"
    assert manifest["curated_publish_allowed"] is True
    assert (output / "curated" / "fact_sales" / "data.csv").exists()
    reconciliation = __import__("json").loads((output / "reports" / "reconciliation.json").read_text())
    assert reconciliation["row_count_reconciles"] is True
    assert reconciliation["curated_fact_sales_rows"] == 1
