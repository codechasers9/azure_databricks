# Landing path
customers_path = (
    "/Volumes/ecom_catalog/landing/files/incremental/customers_scd2"
)

# Bronze table
bronze_customers_table = (
    "ecom_catalog.bronze.customers_scd2"
)

# Auto Loader schema location
customers_schema_location = (
    "/Volumes/ecom_catalog/bronze/autoloader_state/"
    "customers_scd2_schema"
)

# Bronze checkpoint
customers_checkpoint = (
    "/Volumes/ecom_catalog/bronze/autoloader_state/"
    "customers_scd2_bronze_checkpoint"
)

# Silver table
silver_customers_scd2_table = (
    "ecom_catalog.silver.customers_scd2"
)

# Silver checkpoint
silver_customers_scd2_checkpoint = (
    "/Volumes/ecom_catalog/bronze/autoloader_state/"
    "customers_scd2_silver_checkpoint"
)