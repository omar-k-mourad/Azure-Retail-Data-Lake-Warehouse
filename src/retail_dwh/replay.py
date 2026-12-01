"""Replay the Olist history as daily extracts, to simulate a live shop feeding the lake.

The full Olist dataset sits in the ``source`` zone (the shop's own system). Each call
releases the next day as a **full daily extract**: all tables as they stood at the end of
that day, written to ``raw/extracts/<YYYY-MM-DD>/`` and closed by ``_ready.json``. Earlier
extracts are never changed, so ``raw`` stays append-only.

"As they stood" means nothing from the future leaks in:

* orders appear on their purchase day; approval, carrier hand-off and delivery dates
  appear only once they have happened, and the status is rolled back to match
  (``created`` -> ``approved`` -> ``shipped`` -> ``delivered``);
* order items and payments appear with their order; reviews appear on the day they were
  written, and their answer once it was given;
* customers, products and sellers appear with their first order;
* geolocation and the category translation are reference data: they are delivered once,
  in the first (base) extract.

The pipeline job reads, for each file, the newest complete extract that contains it
(see ``sources.LakeRawSource``).
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from io import BytesIO, StringIO

import pandas as pd

from .lake import Lake

EXTRACTS = "extracts"
READY = "_ready.json"
DEFAULT_BASE_DATE = date(2018, 7, 31)

CUSTOMERS = "olist_customers_dataset.csv"
GEOLOCATION = "olist_geolocation_dataset.csv"
ITEMS = "olist_order_items_dataset.csv"
PAYMENTS = "olist_order_payments_dataset.csv"
REVIEWS = "olist_order_reviews_dataset.csv"
ORDERS = "olist_orders_dataset.csv"
PRODUCTS = "olist_products_dataset.csv"
SELLERS = "olist_sellers_dataset.csv"
TRANSLATION = "product_category_name_translation.csv"
DAILY_FILES = [CUSTOMERS, ITEMS, PAYMENTS, REVIEWS, ORDERS, PRODUCTS, SELLERS]
STATIC_FILES = [GEOLOCATION, TRANSLATION]

# Order lifecycle timestamps, in the order they happen, and the status each one implies.
LIFECYCLE = [
    ("order_approved_at", "approved"),
    ("order_delivered_carrier_date", "shipped"),
    ("order_delivered_customer_date", "delivered"),
]


# ---------------------------------------------------------------------------
# the as-of cut (pure functions on string-typed frames)
# ---------------------------------------------------------------------------

def read_text_csv(data: bytes) -> pd.DataFrame:
    """Read a CSV keeping every value exactly as text (empty fields stay empty strings)."""
    return pd.read_csv(BytesIO(data), dtype=str, keep_default_na=False)


def _cutoff(day: date) -> str:
    """Exclusive upper bound for ``day``. Olist timestamps are ISO text, so text order is time order."""
    return (day + timedelta(days=1)).isoformat()


def as_of(tables: dict[str, pd.DataFrame], day: date) -> dict[str, pd.DataFrame]:
    """The daily tables as they stood at the end of ``day``."""
    cutoff = _cutoff(day)
    orders = tables[ORDERS]
    orders = orders[orders["order_purchase_timestamp"] < cutoff].copy()
    rolled_back = pd.Series(False, index=orders.index)
    for column, _ in LIFECYCLE:
        future = orders[column] >= cutoff
        orders.loc[future, column] = ""
        rolled_back |= future
    if rolled_back.any():
        status = pd.Series("created", index=orders.index)
        for column, name in LIFECYCLE:
            status = status.mask(orders[column] != "", name)
        orders.loc[rolled_back, "order_status"] = status[rolled_back]

    order_ids = set(orders["order_id"])
    items = tables[ITEMS][tables[ITEMS]["order_id"].isin(order_ids)]
    payments = tables[PAYMENTS][tables[PAYMENTS]["order_id"].isin(order_ids)]
    reviews = tables[REVIEWS]
    reviews = reviews[reviews["order_id"].isin(order_ids) & (reviews["review_creation_date"] < cutoff)].copy()
    reviews.loc[reviews["review_answer_timestamp"] >= cutoff, "review_answer_timestamp"] = ""
    customers = tables[CUSTOMERS][tables[CUSTOMERS]["customer_id"].isin(set(orders["customer_id"]))]
    products = tables[PRODUCTS][tables[PRODUCTS]["product_id"].isin(set(items["product_id"]))]
    sellers = tables[SELLERS][tables[SELLERS]["seller_id"].isin(set(items["seller_id"]))]
    return {ORDERS: orders, ITEMS: items, PAYMENTS: payments, REVIEWS: reviews,
            CUSTOMERS: customers, PRODUCTS: products, SELLERS: sellers}


def activity(tables: dict[str, pd.DataFrame], day: date) -> dict[str, int]:
    """What happened on ``day``: the numbers shown for each released extract."""
    start, end = day.isoformat(), _cutoff(day)

    def on_day(frame: pd.DataFrame, column: str) -> int:
        return int(((frame[column] >= start) & (frame[column] < end)).sum())

    orders, reviews = tables[ORDERS], tables[REVIEWS]
    return {
        "orders_placed": on_day(orders, "order_purchase_timestamp"),
        "orders_approved": on_day(orders, "order_approved_at"),
        "orders_shipped": on_day(orders, "order_delivered_carrier_date"),
        "orders_delivered": on_day(orders, "order_delivered_customer_date"),
        "reviews_written": on_day(reviews, "review_creation_date"),
    }


def data_end(tables: dict[str, pd.DataFrame]) -> date:
    """Last day on which anything happens in the source (no extract is released after it)."""
    columns = [(ORDERS, "order_purchase_timestamp")] + [(ORDERS, c) for c, _ in LIFECYCLE] \
        + [(REVIEWS, "review_creation_date"), (REVIEWS, "review_answer_timestamp")]
    latest = max(tables[name][column].max() for name, column in columns)
    return date.fromisoformat(latest[:10])


# ---------------------------------------------------------------------------
# reading and writing extracts in the lake
# ---------------------------------------------------------------------------

def ready_days(lake: Lake) -> list[str]:
    """Extract days that are complete (their ``_ready.json`` exists), oldest first."""
    return sorted(rel.split("/")[1] for rel in lake.glob("raw", f"{EXTRACTS}/*/{READY}"))


def _to_csv(frame: pd.DataFrame) -> bytes:
    buffer = StringIO()
    frame.to_csv(buffer, index=False)
    return buffer.getvalue().encode("utf-8")


def _write_ready(lake: Lake, day: str, payload: dict) -> None:
    """Written last: Data Factory's storage event trigger starts the pipeline on this file."""
    lake.write_json("raw", f"{EXTRACTS}/{day}/{READY}", payload)


def replay(lake: Lake, days: int = 1, base_date: date = DEFAULT_BASE_DATE,
           reset: bool = False) -> dict:
    """Release the next ``days`` daily extracts (or the base extract on first use).

    ``reset`` removes every daily extract after the base one and re-marks the base as
    ready, which triggers a pipeline run that rolls the platform back to the base date.
    """
    released = ready_days(lake)
    if reset:
        if not released:
            raise ValueError("Nothing to reset: no extract has been released yet")
        for day in released[1:]:
            lake.remove("raw", f"{EXTRACTS}/{day}", recursive=True)
        base = lake.read_json("raw", f"{EXTRACTS}/{released[0]}/{READY}")
        base["reset_at_utc"] = datetime.now(timezone.utc).isoformat()
        _write_ready(lake, released[0], base)
        return {"action": "reset", "extract_date": released[0], "removed": released[1:]}

    tables = {name: read_text_csv(lake.read_bytes("source", name)) for name in DAILY_FILES}
    end = data_end(tables)
    results = []
    if not released:
        results.append(_release(lake, tables, base_date, kind="base"))
        days -= 1
    last = date.fromisoformat(results[-1]["extract_date"] if results else released[-1])
    for _ in range(max(days, 0)):
        nxt = last + timedelta(days=1)
        if nxt > end:
            results.append({"action": "none", "note": f"The source has no activity after {end}; replay is complete."})
            break
        results.append(_release(lake, tables, nxt, kind="daily"))
        last = nxt
    return {"action": "release", "released": results}


def _release(lake: Lake, tables: dict[str, pd.DataFrame], day: date, kind: str) -> dict:
    folder = f"{EXTRACTS}/{day.isoformat()}"
    snapshot = as_of(tables, day)
    rows = {}
    for name, frame in snapshot.items():
        lake.write_bytes("raw", f"{folder}/{name}", _to_csv(frame))
        rows[name] = int(len(frame))
    if kind == "base":  # reference data is delivered once, unchanged
        for name in STATIC_FILES:
            lake.write_bytes("raw", f"{folder}/{name}", lake.read_bytes("source", name))
            rows[name] = None
    payload = {
        "extract_date": day.isoformat(),
        "kind": kind,
        "contents": "full extract as of the end of the day (replay of the Olist history)",
        "rows": rows,
        "activity_that_day": activity(tables, day),
        "released_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    _write_ready(lake, day.isoformat(), payload)
    return payload
