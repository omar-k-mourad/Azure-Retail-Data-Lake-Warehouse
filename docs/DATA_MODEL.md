# Data model

The curated layer is a star schema of Delta tables in the lakehouse `lh_retail`, written by `nb_transform`. Row counts are for the base load (history to 31 Jul 2018); each day of August adds a few hundred rows.

```mermaid
erDiagram
  DIM_PRODUCT ||--o{ FACT_SALES : product_key
  DIM_CUSTOMER ||--o{ FACT_SALES : customer_key
  DIM_STORE ||--o{ FACT_SALES : store_key
  DIM_DATE ||--o{ FACT_SALES : date_key
  FACT_SALES {
    string order_id PK
    int order_item_id PK
    long product_key FK
    long customer_key FK
    long store_key FK
    long date_key FK
    double sales_amount
    double freight_value
    string order_status
    int year
    int month
  }
  DIM_PRODUCT { long product_key PK
    string product_id UK }
  DIM_CUSTOMER { long customer_key PK
    string customer_id UK }
  DIM_STORE { long store_key PK
    string seller_id UK }
  DIM_DATE { long date_key PK
    date full_date }
```

## fact_sales (105,401 rows)

**Grain:** one row per order line, `order_id + order_item_id`.

| Column | Type | Meaning |
|---|---|---|
| order_id | string | The order (degenerate dimension); with `order_item_id` the key of the table |
| order_item_id | int | Line number within the order |
| product_key, customer_key, store_key | long | Surrogate keys of the dimensions |
| date_key | long | Purchase date as YYYYMMDD |
| sales_amount | double | Item price in BRL, without freight |
| freight_value | double | Freight for the line, kept separate |
| order_status | string | Status at the end of the extract's day (created, approved, invoiced, processing, shipped, delivered, canceled, unavailable) |
| year, month | int | From `date_key`; the table is partitioned by them |

## dim_product (30,860 rows)

| Column | Meaning |
|---|---|
| product_key | Surrogate key |
| product_id | Natural key |
| product_category_name | Category in Portuguese (may be empty) |
| product_category_name_english | Category in English; empty when the category has no translation (rule DQ38) |
| product_name_lenght, product_description_lenght | Length of name and description in characters (spelled as in the source) |
| product_photos_qty, product_weight_g, product_length_cm, product_height_cm, product_width_cm | Photos and package size (may be empty) |

## dim_customer (92,909 rows)

| Column | Meaning |
|---|---|
| customer_key | Surrogate key |
| customer_id | Natural key. Olist creates one per order; orders reference it |
| customer_unique_id | The person across orders; use it to count customers and repeat buyers |
| customer_zip_code_prefix, customer_city, customer_state | Location; the state is a Brazilian UF code |

## dim_store (2,940 rows)

| Column | Meaning |
|---|---|
| store_key | Surrogate key |
| seller_id | Natural key |
| seller_zip_code_prefix, seller_city, seller_state | Seller location |

Olist is a marketplace: its "stores" are sellers, not physical shops. The dimension keeps the name Dim Store from the project model.

## dim_date (696 rows)

| Column | Meaning |
|---|---|
| date_key | YYYYMMDD |
| full_date | The date |
| day, month, quarter, year | Calendar parts |
| month_name | English month name |

Generated for every day from the first to the last purchase date, so days without sales still exist.

## Surrogate keys

A product, customer or seller that is already in the curated table keeps its key for good; a new one gets the highest key + 1, + 2, … in the order of the source file. Keys therefore never change between days, which keeps Power BI relationships and any saved analysis valid. `full_refresh = True` numbers the current members 1…n again.

Attributes are overwritten when they change (slowly changing dimension Type 1). Keeping attribute history (Type 2) is not needed for the sales questions.

## Modelling decisions

- **Payments are not joined to the fact.** An order can have several items and several payments; joining them would multiply sales. Payment totals are compared with item totals at order level instead.
- **Revenue is the item price.** Freight is a separate measure; canceled and unavailable orders are excluded from revenue in the reporting views.
- **Geolocation and reviews are validated but not modelled.** Geolocation has a million rows at zip-prefix level and is not needed by the sales questions; reviews are not part of the required analysis.
- **Only the purchase timestamp is required.** Approval, carrier and delivery dates are optional lifecycle events.

## Audit tables

| Table | One row per | Columns |
|---|---|---|
| `pipeline_runs` | run of `nb_transform`, including failed runs | run_id, extract_date, status (`SUCCESS`, `SUCCESS_WITH_WARNINGS`, `FAILED_QUALITY`, `FAILED_CHECKS`), started/finished time, duration, rules, failed_rules, critical_failures, changes (rows inserted and updated per table, JSON), note |
| `dq_results` | rule per run | run_id, entity, rule_id, rule_name, severity, status, input_rows, failed_rows, failure_rate_pct, executed_at_utc |
| `dq_quarantine` | rejected or flagged row | run_id, entity, rule_id, rule_name, severity, action (`REJECTED` / `FLAGGED`), record_json (the row), recorded_at_utc |

## Reporting views (SQL analytics endpoint)

| View | Answers |
|---|---|
| `rpt.vw_sales_detail` | Every order line with its product category, customer, seller and date (the base of the others) |
| `rpt.vw_monthly_sales_by_store_category` | Monthly revenue by seller and category |
| `rpt.vw_customer_purchase_history` | Orders, items and spend per customer |
| `rpt.vw_top_performers` | Ranked products, categories and sellers by revenue |
