import pandas as pd

from retail_dwh.transform import build_fact_sales, build_dimensions


def sample_data():
    return {
        "products": pd.DataFrame({"product_id": ["p1"], "product_category_name": ["cat"]}),
        "category_translation": pd.DataFrame({"product_category_name": ["cat"], "product_category_name_english": ["category"]}),
        "customers": pd.DataFrame({"customer_id": ["c1"], "customer_unique_id": ["u1"], "customer_zip_code_prefix": [1], "customer_city": ["x"], "customer_state": ["SP"]}),
        "sellers": pd.DataFrame({"seller_id": ["s1"], "seller_zip_code_prefix": [2], "seller_city": ["y"], "seller_state": ["SP"]}),
        "orders": pd.DataFrame({"order_id": ["o1"], "customer_id": ["c1"], "order_purchase_timestamp": ["2018-01-01 10:00:00"], "order_status": ["delivered"]}),
        "order_items": pd.DataFrame({"order_id": ["o1"], "order_item_id": [1], "product_id": ["p1"], "seller_id": ["s1"], "price": [10.0], "freight_value": [2.0]}),
    }


def test_fact_grain_and_no_payment_join():
    d = sample_data()
    dims = build_dimensions(d)
    fact = build_fact_sales(d, dims)
    assert len(fact) == 1
    assert fact.iloc[0]["sales_amount"] == 10.0
    assert fact.iloc[0]["freight_value"] == 2.0
    assert fact["order_item_id"].nunique() == 1


def test_dimension_keys_are_unique_and_fact_date_key_resolves():
    d = sample_data()
    dims = build_dimensions(d)
    fact = build_fact_sales(d, dims)
    assert dims["dim_product"]["product_key"].is_unique
    assert dims["dim_customer"]["customer_key"].is_unique
    assert dims["dim_store"]["store_key"].is_unique
    assert fact["date_key"].notna().all()
    assert fact["date_key"].isin(dims["dim_date"]["date_key"]).all()
