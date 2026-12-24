# Azure Databricks Medallion Architecture Demo Dataset

Fictional online electronics retailer; all records are synthetic.

## Files
- customers.csv / customers.json: customer master
- orders.csv / orders.json: order headers
- products.csv / products.json: product master
- order_items.csv / order_items.json: order lines

## Relationships
- orders.customer_id -> customers.customer_id
- order_items.order_id -> orders.order_id
- order_items.product_id -> products.product_id

## Intentional data-quality issues
- customers: duplicate C1003, trailing whitespace in city, alternate date format.
- orders: unknown customer C9999, inconsistent order status casing/whitespace.
- order_items: unknown product P9999, negative quantity, discount above 100%.

<<<<<<< HEAD
## Layers
=======
## layers
>>>>>>> 40112f7d06a49b4f2ffc5ee722656a4b888a2031
1. Landing: store files as received without business transformations.
2. Bronze: ingest raw records into Delta tables; add _source_file, _ingested_at, _batch_id.
3. Silver: trim whitespace, normalize status, parse dates, deduplicate customers, validate foreign keys and quarantine invalid quantity/discount rows.
4. Gold: create business-ready aggregates and joined datasets.

Suggested Gold tables:
- gold.sales_by_day
- gold.revenue_by_product
- gold.customer_order_summary
- gold.sales_by_city

Line revenue formula: quantity * unit_price * (1 - discount_pct / 100).
Decide whether cancelled/returned orders are excluded from sales metrics and explain that business rule.

Suggested Unity Catalog namespace (replace main with your catalog):
- main.bronze.customers_raw
- main.silver.customers
- main.gold.revenue_by_product
