# Data dictionary

Star schema built by `src/retail_dwh/transform.py` (curated Parquet) and loaded into Azure SQL (`sql/10_azure_sql_warehouse.sql`). Row counts are from run `20261127T230247Z_7228eb5f`. Diagram: [STAR_SCHEMA.mmd](STAR_SCHEMA.mmd).

## Fact Sales (`fact_sales` / `dw.FactSales`), 112,650 rows

**Grain:** one row per `order_id + order_item_id` (one product line in an order).

| Column | Curated type | Warehouse type | Meaning |
|---|---|---|---|
| order_id | string | VARCHAR(32) | Olist order identifier (degenerate dimension); part of the primary key |
| order_item_id | int | INT | Line number within the order; part of the primary key |
| product_key | int64 | BIGINT, FK | Dim Product |
| customer_key | int64 | BIGINT, FK | Dim Customer |
| store_key | int64 | BIGINT, FK | Dim Store (seller) |
| date_key | int64 | INT, FK | Purchase date, YYYYMMDD |
| sales_amount | float | DECIMAL(12,2) | Item price; excludes freight |
| freight_value | float | DECIMAL(12,2) | Freight for the line, kept separate |
| order_status | string | VARCHAR(16) | Order status at extraction (delivered, shipped, canceled, …) |

## Dim Product (`dim_product` / `dw.DimProduct`), 32,951 rows

| Column | Meaning |
|---|---|
| product_key | Surrogate key (stable across runs) |
| product_id | Natural key from Olist (unique) |
| product_category_name | Category in Portuguese (may be empty) |
| product_category_name_english | Category in English from the translation file (empty for the 13 products whose category has no translation, flagged by DQ38) |
| product_name_lenght, product_description_lenght | Length of the product name and description in characters. Spelled as in the source; the warehouse names them `product_name_length`, `product_description_length` |
| product_photos_qty | Number of photos |
| product_weight_g, product_length_cm, product_height_cm, product_width_cm | Package weight and size (may be empty) |

## Dim Customer (`dim_customer` / `dw.DimCustomer`), 99,441 rows

| Column | Meaning |
|---|---|
| customer_key | Surrogate key |
| customer_id | Natural key. Olist creates one per order, so it is what orders reference |
| customer_unique_id | The person across orders; use it for repeat-customer analysis (95,420 distinct buyers in the revenue queries) |
| customer_zip_code_prefix, customer_city, customer_state | Location; state is a Brazilian UF code (checked by DQ33) |

## Dim Store (`dim_store` / `dw.DimStore`), 3,095 rows

| Column | Meaning |
|---|---|
| store_key | Surrogate key |
| seller_id | Natural key |
| seller_zip_code_prefix, seller_city, seller_state | Seller location |

**Caveat:** Olist contains sellers (merchants on a marketplace), not physical stores. This dimension is a seller dimension named Dim Store to match the project model.

## Dim Date (`dim_date` / `dw.DimDate`), 774 rows

| Column | Meaning |
|---|---|
| date_key | YYYYMMDD, e.g. 20170315 |
| full_date | The date (UTC). Staged as nanoseconds since 1970 in `stg.DimDate` and converted by the swap procedure |
| day, month, quarter, year | Calendar parts |
| month_name | English month name |

Generated in code for every day from the first to the last purchase date (4 Sep 2016 to 17 Oct 2018).

## Surrogate keys

Natural keys that were published before keep their surrogate key; new natural keys get `max + 1`; keys of removed members are never reused. `--full-refresh` reassigns 1…n. See [OPERATIONS_IDEMPOTENCY_INCREMENTAL.md](OPERATIONS_IDEMPOTENCY_INCREMENTAL.md).

## Modelling rules

- Never join payment rows to Fact Sales: an order can have several items and several payments. Compare totals at order level instead.
- Geolocation (over a million rows) must be reduced to one row per zip prefix before any join; it is validated but not modelled.
- Reviews are validated but not modelled; they are not needed for the required sales questions.
- Missing optional attributes and lifecycle dates are allowed; only the purchase timestamp is required.
- Attributes are overwritten on each load (Type 1); history (Type 2) is out of scope.
