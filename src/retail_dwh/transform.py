import pandas as pd

DATE_COLUMNS = {
    "orders": ["order_purchase_timestamp", "order_approved_at",
               "order_delivered_carrier_date", "order_delivered_customer_date",
               "order_estimated_delivery_date"],
    "order_items": ["shipping_limit_date"],
    "reviews": ["review_creation_date", "review_answer_timestamp"],
}

def clean_entity(entity: str, df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    for col in DATE_COLUMNS.get(entity, []):
        if col in out:
            out[col] = pd.to_datetime(out[col], errors="coerce", utc=True)
    for col in out.select_dtypes(include="object").columns:
        out[col] = out[col].astype("string").str.strip()
    if entity == "order_items":
        for col in ["price", "freight_value"]:
            out[col] = pd.to_numeric(out[col], errors="coerce")
    if entity == "payments":
        for col in ["payment_value", "payment_installments", "payment_sequential"]:
            out[col] = pd.to_numeric(out[col], errors="coerce")
    if entity == "reviews" and "review_score" in out:
        out["review_score"] = pd.to_numeric(out["review_score"], errors="coerce")
    return out

# dimension name -> (natural key column, surrogate key column)
DIMENSION_KEYS = {
    "dim_product": ("product_id", "product_key"),
    "dim_customer": ("customer_id", "customer_key"),
    "dim_store": ("seller_id", "store_key"),
}


def assign_surrogate_keys(
    frame: pd.DataFrame,
    natural_key: str,
    surrogate_key: str,
    previous: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Insert a surrogate key column that is stable across pipeline runs.

    Natural keys already published in a previous curated run keep their surrogate
    key. New natural keys receive max(previous key) + 1, +2, ... in source order.
    Without a previous key map, keys are 1..n in source order (initial load).
    Keys of natural keys that disappeared are never reused.
    """
    out = frame.copy()
    if previous is not None and not previous.empty:
        key_map = previous[[natural_key, surrogate_key]].drop_duplicates(natural_key)
        key_map = key_map.set_index(natural_key)[surrogate_key]
        keys = out[natural_key].map(key_map)
        next_key = int(key_map.max()) + 1 if len(key_map) else 1
        new_rows = keys.isna()
        keys.loc[new_rows] = range(next_key, next_key + int(new_rows.sum()))
        out.insert(0, surrogate_key, keys.astype("int64"))
    else:
        out.insert(0, surrogate_key, range(1, len(out) + 1))
        out[surrogate_key] = out[surrogate_key].astype("int64")
    return out


def build_dimensions(
    d: dict[str, pd.DataFrame],
    previous_keys: dict[str, pd.DataFrame] | None = None,
) -> dict[str, pd.DataFrame]:
    previous_keys = previous_keys or {}
    products = d["products"].merge(
        d["category_translation"], on="product_category_name", how="left", validate="many_to_one"
    )
    # Source-key uniqueness is validated in the quality layer. Keep deterministic
    # defensive deduplication here so dimension surrogate keys remain one-to-one.
    sources = {
        "dim_product": products,
        "dim_customer": d["customers"],
        "dim_store": d["sellers"],
    }
    built = {}
    for dim_name, (natural_key, surrogate_key) in DIMENSION_KEYS.items():
        frame = sources[dim_name].drop_duplicates(natural_key, keep="first")
        built[dim_name] = assign_surrogate_keys(
            frame, natural_key, surrogate_key, previous_keys.get(dim_name)
        )
    dim_product, dim_customer, dim_store = (
        built["dim_product"], built["dim_customer"], built["dim_store"]
    )
    orders = d["orders"]
    dates = pd.to_datetime(orders["order_purchase_timestamp"], errors="coerce", utc=True).dropna()
    if len(dates):
        start, end = dates.min().date(), dates.max().date()
        calendar = pd.date_range(start=start, end=end, freq="D", tz="UTC")
    else:
        calendar = pd.DatetimeIndex([], tz="UTC")
    dim_date = pd.DataFrame({"full_date": calendar})
    dim_date["date_key"] = dim_date["full_date"].dt.strftime("%Y%m%d").astype("int64") if len(dim_date) else pd.Series(dtype="int64")
    dim_date["day"] = dim_date["full_date"].dt.day.astype("int16")
    dim_date["month"] = dim_date["full_date"].dt.month.astype("int8")
    dim_date["month_name"] = dim_date["full_date"].dt.month_name()
    dim_date["quarter"] = dim_date["full_date"].dt.quarter.astype("int8")
    dim_date["year"] = dim_date["full_date"].dt.year.astype("int16")
    return {
        "dim_product": dim_product, "dim_customer": dim_customer,
        "dim_store": dim_store, "dim_date": dim_date
    }

def build_fact_sales(d: dict[str, pd.DataFrame], dims: dict[str, pd.DataFrame]) -> pd.DataFrame:
    # Grain: one row per order_id + order_item_id. Do not join payment rows here.
    fact = d["order_items"].merge(
        d["orders"][["order_id", "customer_id", "order_purchase_timestamp", "order_status"]],
        on="order_id", how="left", validate="many_to_one"
    )
    fact = fact.merge(
        dims["dim_product"][["product_id", "product_key"]],
        on="product_id", how="left", validate="many_to_one"
    )
    fact = fact.merge(
        dims["dim_customer"][["customer_id", "customer_key"]],
        on="customer_id", how="left", validate="many_to_one"
    )
    fact = fact.merge(
        dims["dim_store"][["seller_id", "store_key"]],
        on="seller_id", how="left", validate="many_to_one"
    )
    fact["order_purchase_timestamp"] = pd.to_datetime(
        fact["order_purchase_timestamp"], errors="coerce", utc=True
    )
    fact["date_key"] = fact["order_purchase_timestamp"].dt.strftime("%Y%m%d")
    fact["date_key"] = pd.to_numeric(fact["date_key"], errors="coerce").astype("Int64")
    date_lookup = dims["dim_date"][["date_key"]].copy()
    date_lookup["date_key"] = pd.to_numeric(date_lookup["date_key"], errors="coerce").astype("Int64")
    fact = fact.merge(
        date_lookup, on="date_key", how="left", validate="many_to_one"
    )
    keep = [
        "order_id", "order_item_id", "product_key", "customer_key",
        "store_key", "date_key", "price", "freight_value", "order_status"
    ]
    fact = fact[keep].rename(columns={
        "price": "sales_amount", "freight_value": "freight_value"
    })
    return fact
