catalog_name = "ecom_catalog"

landing_path = "/Volumes/ecom_catalog/landing/files"

customers_path = f"{landing_path}/customers/"

state_path = "/Volumes/ecom_catalog/bronze/autoloader_state"

customers_schema_location = f"{state_path}/customers_schema"

bronze_checkpoint = f"{state_path}/customers_bronze_checkpoint"

silver_checkpoint = f"{state_path}/customers_silver_checkpoint"

silver_display_checkpoint = f"{state_path}/silver_display_checkpoint"

bronze_customers_table = f"{catalog_name}.bronze.customers"

silver_customers_table = f"{catalog_name}.silver.customers"