# Databricks notebook source
from datetime import datetime

# Processing Date
process_date = "2026-12-16"

file_date = datetime.strptime(
    process_date, "%Y-%m-%d"
).strftime("%Y%m%d")


# Catalog Configuration
catalog_name = "ecom_catalog"

landing_schema = "landing"
bronze_schema = "bronze"
silver_schema = "silver"
gold_schema = "gold"


# Landing Layer Path
landing_path = "/Volumes/ecom_catalog/landing/files"

#auto loader variables
state_path = "/Volumes/ecom_catalog/bronze/autoloader_state"

customers_schema_location = f"{state_path}/customers_schema"

bronze_checkpoint = f"{state_path}/customers_bronze_checkpoint"

silver_checkpoint = f"{state_path}/customers_silver_checkpoint"

# Source File Paths
customers_file_path = f"{landing_path}/customers/customers_{file_date}.csv"

products_file_path = f"{landing_path}/products/products_{file_date}.csv" #/Volumes/ecom_catalog/landing/files/products/products_20261213.csv

orders_file_path = f"{landing_path}/orders/orders_{file_date}.csv"

order_items_file_path = f"{landing_path}/order_items/order_items_{file_date}.csv"


# Bronze Target Tables
bronze_customers_table = f"{catalog_name}.{bronze_schema}.customers"  

bronze_products_table = f"{catalog_name}.{bronze_schema}.products"

bronze_orders_table = f"{catalog_name}.{bronze_schema}.orders"

bronze_order_items_table = f"{catalog_name}.{bronze_schema}.order_items"


# Silver Target Tables
silver_customers_table = f"{catalog_name}.{silver_schema}.customers"

silver_products_table = f"{catalog_name}.{silver_schema}.products"

silver_orders_table = f"{catalog_name}.{silver_schema}.orders"

silver_order_items_table = f"{catalog_name}.{silver_schema}.order_items"


# Gold Target Tables
gold_dim_customers_table = f"{catalog_name}.{gold_schema}.dim_customers"

gold_dim_products_table = f"{catalog_name}.{gold_schema}.dim_products"

gold_dim_date_table = f"{catalog_name}.{gold_schema}.dim_date"

gold_fact_sales_table = f"{catalog_name}.{gold_schema}.fact_sales"