"""Daily replay: the as-of cut, newest-extract reading, and reset."""
from datetime import date
from io import BytesIO
import json

import pandas as pd

from retail_dwh import replay as rp
from retail_dwh.lake import Lake
from retail_dwh.sources import LakeRawSource


def frame(rows):
    return pd.DataFrame(rows).astype(str)


ORDERS = [
    # placed and delivered before the base date
    {"order_id": "o1", "customer_id": "c1", "order_status": "delivered", "order_purchase_timestamp": "2018-07-01 10:00:00",
     "order_approved_at": "2018-07-01 11:00:00", "order_delivered_carrier_date": "2018-07-02 09:00:00",
     "order_delivered_customer_date": "2018-07-05 12:00:00", "order_estimated_delivery_date": "2018-07-10 00:00:00"},
    # placed before the base date, shipped and delivered after it
    {"order_id": "o2", "customer_id": "c2", "order_status": "delivered", "order_purchase_timestamp": "2018-07-31 20:00:00",
     "order_approved_at": "2018-07-31 21:00:00", "order_delivered_carrier_date": "2018-08-01 09:00:00",
     "order_delivered_customer_date": "2018-08-02 15:00:00", "order_estimated_delivery_date": "2018-08-10 00:00:00"},
    # placed on 1 Aug, approved the next day
    {"order_id": "o3", "customer_id": "c3", "order_status": "shipped", "order_purchase_timestamp": "2018-08-01 23:00:00",
     "order_approved_at": "2018-08-02 01:00:00", "order_delivered_carrier_date": "2018-08-03 10:00:00",
     "order_delivered_customer_date": "", "order_estimated_delivery_date": "2018-08-20 00:00:00"},
]
TABLES = {
    rp.ORDERS: ORDERS,
    rp.CUSTOMERS: [{"customer_id": c, "customer_unique_id": "u" + c, "customer_zip_code_prefix": "1",
                    "customer_city": "x", "customer_state": "SP"} for c in ("c1", "c2", "c3")],
    rp.ITEMS: [{"order_id": o, "order_item_id": "1", "product_id": p, "seller_id": s,
                "shipping_limit_date": "2018-08-05 00:00:00", "price": "10.0", "freight_value": "1.0"}
               for o, p, s in (("o1", "p1", "s1"), ("o2", "p2", "s1"), ("o3", "p3", "s2"))],
    rp.PAYMENTS: [{"order_id": o, "payment_sequential": "1", "payment_type": "boleto",
                   "payment_installments": "1", "payment_value": "11.0"} for o in ("o1", "o2", "o3")],
    rp.REVIEWS: [{"review_id": "r1", "order_id": "o1", "review_score": "5", "review_comment_title": "",
                  "review_comment_message": "", "review_creation_date": "2018-07-06 00:00:00",
                  "review_answer_timestamp": "2018-08-01 08:00:00"},
                 {"review_id": "r2", "order_id": "o2", "review_score": "4", "review_comment_title": "",
                  "review_comment_message": "", "review_creation_date": "2018-08-03 00:00:00",
                  "review_answer_timestamp": "2018-08-04 00:00:00"}],
    rp.PRODUCTS: [{"product_id": p, "product_category_name": "cat", "product_name_lenght": "1",
                   "product_description_lenght": "1", "product_photos_qty": "1", "product_weight_g": "1",
                   "product_length_cm": "1", "product_height_cm": "1", "product_width_cm": "1"} for p in ("p1", "p2", "p3")],
    rp.SELLERS: [{"seller_id": s, "seller_zip_code_prefix": "1", "seller_city": "x", "seller_state": "SP"} for s in ("s1", "s2")],
    rp.GEOLOCATION: [{"geolocation_zip_code_prefix": "1", "geolocation_lat": "-23.5", "geolocation_lng": "-46.6",
                      "geolocation_city": "x", "geolocation_state": "SP"}],
    rp.TRANSLATION: [{"product_category_name": "cat", "product_category_name_english": "category"}],
}


def seeded_lake(tmp_path) -> Lake:
    lake = Lake.local(tmp_path / "lake")
    for name, rows in TABLES.items():
        lake.write_bytes("source", name, frame(rows).to_csv(index=False).encode("utf-8"))
    return lake


def test_as_of_hides_the_future_and_rolls_status_back():
    tables = {name: frame(rows) for name, rows in TABLES.items() if name in rp.DAILY_FILES}
    cut = rp.as_of(tables, date(2018, 7, 31))
    orders = cut[rp.ORDERS].set_index("order_id")
    assert list(orders.index) == ["o1", "o2"]
    assert orders.loc["o1", "order_status"] == "delivered"          # nothing hidden: unchanged
    assert orders.loc["o2", "order_status"] == "approved"           # shipped and delivered later
    assert orders.loc["o2", "order_delivered_carrier_date"] == ""
    assert orders.loc["o2", "order_delivered_customer_date"] == ""
    assert set(cut[rp.CUSTOMERS]["customer_id"]) == {"c1", "c2"}
    assert set(cut[rp.PRODUCTS]["product_id"]) == {"p1", "p2"}
    assert set(cut[rp.SELLERS]["seller_id"]) == {"s1"}
    reviews = cut[rp.REVIEWS].set_index("review_id")
    assert list(reviews.index) == ["r1"]                             # r2 is written on 3 Aug
    assert reviews.loc["r1", "review_answer_timestamp"] == ""        # answered on 1 Aug

    later = rp.as_of(tables, date(2018, 8, 2))[rp.ORDERS].set_index("order_id")
    assert later.loc["o2", "order_status"] == "delivered"
    assert later.loc["o3", "order_status"] == "approved"             # final status is shipped (3 Aug)


def test_replay_releases_base_then_days_and_the_job_reads_the_newest(tmp_path):
    lake = seeded_lake(tmp_path)
    rp.replay(lake, days=1)                                          # base: 2018-07-31
    assert rp.ready_days(lake) == ["2018-07-31"]
    assert lake.exists("raw", "extracts/2018-07-31/" + rp.GEOLOCATION)

    rp.replay(lake, days=2)
    assert rp.ready_days(lake) == ["2018-07-31", "2018-08-01", "2018-08-02"]
    assert not lake.exists("raw", "extracts/2018-08-02/" + rp.GEOLOCATION)   # reference data only once
    ready = json.loads(lake.read_bytes("raw", "extracts/2018-08-01/_ready.json"))
    assert ready["activity_that_day"]["orders_placed"] == 1

    source = LakeRawSource(lake)
    files = source.read_files()
    assert len(files) == 9
    orders = pd.read_csv(BytesIO(files[rp.ORDERS]))
    assert set(orders["order_id"]) == {"o1", "o2", "o3"}             # from 2018-08-02
    assert source.description.endswith("raw/extracts/2018-08-02")


def test_incomplete_extract_is_ignored_and_reset_returns_to_base(tmp_path):
    lake = seeded_lake(tmp_path)
    rp.replay(lake, days=2)                                          # base + 1 Aug
    lake.write_bytes("raw", "extracts/2018-08-09/" + rp.ORDERS, b"half written")  # no _ready.json
    source = LakeRawSource(lake)
    source.read_files()
    assert source.description.endswith("raw/extracts/2018-08-01")

    before = LakeRawSource(lake).fingerprint()
    result = rp.replay(lake, reset=True)
    assert result["removed"] == ["2018-08-01"]
    assert rp.ready_days(lake) == ["2018-07-31"]
    assert "reset_at_utc" in json.loads(lake.read_bytes("raw", "extracts/2018-07-31/_ready.json"))
    assert LakeRawSource(lake).fingerprint() != before


def test_replay_stops_after_the_last_day_with_activity(tmp_path):
    lake = seeded_lake(tmp_path)
    result = rp.replay(lake, days=10, base_date=date(2018, 8, 2))
    days = [r.get("extract_date") for r in result["released"]]
    assert days == ["2018-08-02", "2018-08-03", "2018-08-04", None]  # last activity: 4 Aug


def test_lakehouse_layout_runs_replay_and_pipeline_with_audit_in_its_own_folder(tmp_path):
    from retail_dwh.pipeline import run

    lake = Lake.local(tmp_path / "Files", audit_dir="audit")       # the Fabric lakehouse layout
    for name, rows in TABLES.items():
        lake.write_bytes("source", name, frame(rows).to_csv(index=False).encode("utf-8"))
    rp.replay(lake, days=2)
    result = run(LakeRawSource(lake), lake)
    assert result["status"] in {"SUCCESS", "SUCCESS_WITH_WARNINGS"}
    root = tmp_path / "Files"
    assert (root / "audit" / "state" / "pipeline_state.json").exists()
    assert (root / "audit" / "latest" / "run_manifest.json").exists()
    assert (root / "curated" / "fact_sales" / "data.parquet").exists()
    assert not (root / "state").exists()                             # nothing audit-related at the root
