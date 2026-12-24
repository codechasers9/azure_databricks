# Databricks notebook source
display(
    dbutils.fs.ls(
        "/Volumes/ecom_catalog/landing/files/customers/"
    )
)

# COMMAND ----------

# MAGIC %run ./config.py

# COMMAND ----------

import config_auto_loader as config

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS
# MAGIC ecom_catalog.bronze.autoloader_state;

# COMMAND ----------

#print sample variables
print(file_date)
print(products_file_path)
#/Volumes/ecom_catalog/landing/files/products/products_20261213.csv

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime
from zoneinfo import ZoneInfo

# COMMAND ----------

dbutils.fs.rm(config.bronze_checkpoint, True)

# COMMAND ----------

dbutils.fs.rm(config.customers_schema_location, True)

# COMMAND ----------

spark.sql("drop table ecom_catalog.bronze.customers")

# COMMAND ----------

customers_schema = StructType([

    StructField("customer_id", StringType(), True),
    StructField("first_name", StringType(), True),
    StructField("last_name", StringType(), True),
    StructField("email", StringType(), True),
    StructField("city", StringType(), True),
    StructField("state", StringType(), True),
    StructField("signup_date", StringType(), True),
    StructField("segment", StringType(), True)

])

# COMMAND ----------

customers_df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option("cloudFiles.schemaLocation",
            config.customers_schema_location)
    .schema(customers_schema)
    .load(config.customers_path)
)

# COMMAND ----------

customers_bronze_df = (
    customers_df
    .withColumn("ingestion_timestamp", current_timestamp())
    .withColumn("source_file", col("_metadata.file_name"))
)

# COMMAND ----------

bronze_query = (
    customers_bronze_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", config.bronze_checkpoint)
    .trigger(availableNow=True)
    .toTable(config.bronze_customers_table)
)

bronze_query.awaitTermination()

# COMMAND ----------

display(spark.table(config.bronze_customers_table))

# COMMAND ----------

print(customers_file_path)

# COMMAND ----------

display(dbutils.fs.ls(config.customers_path))

# COMMAND ----------

customers_df = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("mode", "PERMISSIVE")
    .schema(customers_schema)
    .load(customers_file_path)
)

display(customers_df)

# COMMAND ----------

customers_df.printSchema()

# COMMAND ----------

customers_bronze_df = customers_df.withColumns({

    "ingestion_timestamp": current_timestamp(),

    "source_file": col("_metadata.file_name")

})

display(customers_bronze_df)

# COMMAND ----------

customer_condition = (
    col("customer_id").isNotNull() &
    (trim(col("customer_id")) != "") &
    col("first_name").isNotNull() &
    (trim(col("first_name")) != "") &
    col("email").isNotNull() &
    (trim(col("email")) != "") 
)

# COMMAND ----------

validate = coalesce(customer_condition, lit(False))
valid_df = customers_bronze_df.filter(validate)
invalid_df = customers_bronze_df.filter(~validate)
display(valid_df)

# COMMAND ----------

print("count of source data : ", customers_bronze_df.count())
print("count of valid data : ", valid_df.count())
print("count of invalid data : ", invalid_df.count())

# COMMAND ----------


(
    valid_df.write
            .format("delta")
            .mode("append")
            .saveAsTable(bronze_customers_table)
)

# COMMAND ----------

display(spark.sql("select * from ecom_catalog.bronze.customers"))

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, DecimalType
products_schema = StructType([

    StructField("product_id", StringType(), True),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("unit_price", DecimalType(12, 2), True),
    StructField("supplier", StringType(), True),
    StructField("active_flag", StringType(), True)

])

# COMMAND ----------

products_file_path = (
    f"{landing_path}/products/products_{file_date}.csv"
)
display(products_file_path)

# COMMAND ----------

products_df = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("mode", "PERMISSIVE")
    .schema(products_schema)
    .load(products_file_path)
)

# COMMAND ----------

products_bronze_df = products_df.withColumns({

    "ingestion_timestamp": current_timestamp(),

    "source_file": col("_metadata.file_name")

})

# COMMAND ----------

display(products_bronze_df)

# COMMAND ----------

products_condition= (
    col("product_id").isNotNull() &
    (trim(col("product_id")) != "") &
    col("product_name").isNotNull() &
    (trim(col("product_name")) != "") &
    col("unit_price").isNotNull() &
    (col("unit_price") > 0)
    
)

# COMMAND ----------

validate_prod = coalesce(products_condition, lit(False))
prod_valid_df = products_bronze_df.filter(validate_prod)
prod_invalid_df = products_bronze_df.filter(~validate_prod)


# COMMAND ----------

display(prod_valid_df)

# COMMAND ----------

display(prod_invalid_df)

# COMMAND ----------

print("count of source data : ", products_bronze_df.count())
print("count of valid data : ", prod_valid_df.count())
print("count of invalid data : ", prod_invalid_df.count())

# COMMAND ----------

(
    prod_valid_df.write
    .format("delta")
    .mode("append")
    .saveAsTable(bronze_products_table)
)


# COMMAND ----------

display(spark.sql("select * from ecom_catalog.bronze.products"))

# COMMAND ----------

orders_schema = StructType([

    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("order_date", StringType(), True),
    StructField("order_status", StringType(), True),
    StructField("payment_method", StringType(), True),
    StructField("shipping_city", StringType(), True)

])

# COMMAND ----------

orders_file_path = (
    f"{landing_path}/orders/orders_{file_date}.csv"
)

# COMMAND ----------

orders_df = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("mode", "PERMISSIVE")
    .schema(orders_schema)
    .load(orders_file_path)
)

# COMMAND ----------

orders_bronze_df = orders_df.withColumns({

    "ingestion_timestamp": current_timestamp(),

    "source_file": col("_metadata.file_name")

})

# COMMAND ----------

display(orders_bronze_df)

# COMMAND ----------

orders_condition = (
    col("order_id").isNotNull() &
    (trim(col("order_id")) != "") &
    col("customer_id").isNotNull() &
    (trim(col("customer_id")) != "") &
    col("order_date").isNotNull() &
    (trim(col("order_date")) != "") 

)

# COMMAND ----------

validate_orders = coalesce(orders_condition,lit(False))
valid_orders_df = orders_bronze_df.filter(validate_orders)
invalid_orders_df = orders_bronze_df.filter(~validate_orders)

# COMMAND ----------

display(valid_orders_df)

# COMMAND ----------

display(invalid_orders_df)

# COMMAND ----------

print("count of source data : ", orders_bronze_df.count())
print("count of valid data : ", valid_orders_df.count())
print("count of invalid data : ", invalid_orders_df.count())

# COMMAND ----------

(
    valid_orders_df.write
    .format("delta")
    .mode("append")
    .saveAsTable(bronze_orders_table)
)

# COMMAND ----------

order_items_schema = StructType([

    StructField("order_item_id", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DecimalType(12, 2), True),
    StructField("discount_pct", DecimalType(5, 2), True)

])

# COMMAND ----------

order_items_file_path = (
    f"{landing_path}/order_items/order_items_{file_date}.csv"
)

# COMMAND ----------

order_items_df = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("mode", "PERMISSIVE")
    .schema(order_items_schema)
    .load(order_items_file_path)
)

# COMMAND ----------

order_items_bronze_df = order_items_df.withColumns({

    "ingestion_timestamp": current_timestamp(),

    "source_file": col("_metadata.file_name")

})

# COMMAND ----------

#order_item_id	order_id	product_id	quantity	unit_price	discount_pct

ord_items_condition = (
    col("order_item_id").isNotNull() &
    (trim(col("order_item_id")) != "") &

    col("order_id").isNotNull() &
    (trim(col("order_id")) != "") &

    col("product_id").isNotNull() &
    (trim(col("product_id")) != "") &

    col("quantity").isNotNull() &
    (trim(col("quantity")) != "") &
    (col("quantity") > 0) &

    col("unit_price").isNotNull() &
    (trim(col("unit_price")) != "") &
    (col("unit_price") > 0) &
    
    col("discount_pct").isNotNull() &
    (trim(col("discount_pct")) != "") &
    (col("discount_pct").between(0,100))

)

# COMMAND ----------

validate_ord_items = coalesce(ord_items_condition,lit(False))
order_items_valid_df = order_items_bronze_df.filter(validate_ord_items)
order_items_invalid_df = order_items_bronze_df.filter(~validate_ord_items)
display(order_items_valid_df)


# COMMAND ----------

display(order_items_invalid_df)

# COMMAND ----------

print("Source Count:", order_items_df.count())

print("Valid Count:", order_items_valid_df.count())

print("Rejected Count:", order_items_invalid_df.count())

# COMMAND ----------

(
    order_items_valid_df.write
    .format("delta")
    .mode("append")
    .saveAsTable(bronze_order_items_table)
)

# COMMAND ----------

# MAGIC %sql
# MAGIC select 'customer' as table_name, count(*) as record_count
# MAGIC from ecom_catalog.bronze.customers
# MAGIC
# MAGIC union all
# MAGIC
# MAGIC select 'products', count(*) 
# MAGIC from ecom_catalog.bronze.products
# MAGIC
# MAGIC union all 
# MAGIC
# MAGIC select 'orders', count(*) 
# MAGIC from ecom_catalog.bronze.orders
# MAGIC
# MAGIC union all
# MAGIC
# MAGIC select 'order_items', count(*) 
# MAGIC from ecom_catalog.bronze.order_items

# COMMAND ----------


display(spark.sql("select * from ecom_catalog.bronze.customers"))

# COMMAND ----------

display(spark.sql("select * from ecom_catalog.bronze.customers"))

# COMMAND ----------

customer_bronze_table_df = spark.table("ecom_catalog.bronze.customers")

# COMMAND ----------

display(customer_bronze_table_df)

# COMMAND ----------

customers_today_file_name = f"customers_{file_date}.csv"
print(customers_today_file_name)

# COMMAND ----------

customer_bronze_table_df = customer_bronze_table_df.filter(col("source_file") == customers_today_file_name)

# COMMAND ----------

display(customer_bronze_table_df)

# COMMAND ----------

customer_silver_df = (
    customer_bronze_table_df.withColumn("first_name",initcap(col("first_name")))
                            .withColumn("last_name",initcap(col("last_name")))
                            .withColumn("email",lower(col("email")))
                            .withColumn("signup_date",to_date(col("signup_date")))
                            .withColumn("segment", upper(col("segment")))
                            .withColumn("silver_ingestion_timestamp",current_timestamp())
                            .dropDuplicates(["customer_id"])
                            
)

# COMMAND ----------

display(customer_silver_df)

# COMMAND ----------

# (
#  customer_silver_df.write
# .mode("overwrite")
# .saveAsTable(silver_customers_table)
# )
from delta.tables import DeltaTable
if not spark.catalog.tableExists(silver_customers_table):
  customer_silver_df.write.mode("overwrite").format("delta").saveAsTable(silver_customers_table)
else:
  delta_table = DeltaTable.forName(spark, silver_customers_table)
  delta_table.alias("target").merge(
    customer_silver_df.alias("source"),
    "target.customer_id = source.customer_id"
  ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

# COMMAND ----------

display(spark.sql("select * from ecom_catalog.bronze.customers"))

# COMMAND ----------

display(spark.sql("select * from ecom_catalog.silver.customers"))

# COMMAND ----------

product_bronze_table_df = spark.table("ecom_catalog.bronze.products")
products_today_file_name = f"products_{file_date}.csv"
print(products_today_file_name)
product_bronze_table_df = product_bronze_table_df.filter(col("source_file") == products_today_file_name)

# COMMAND ----------

display(product_bronze_table_df)


# COMMAND ----------

product_silver_table_df = (
    product_bronze_table_df.withColumn("category", upper(col("category")))
                                       .withColumn("silver_ingestion_timestamp", current_timestamp())
                                        
    
)

# COMMAND ----------

display(product_silver_table_df)

# COMMAND ----------


if not spark.catalog.tableExists(silver_products_table):
  product_silver_table_df.write.mode("overwrite").format("delta").saveAsTable(silver_products_table)
else:
  delta_table_product = DeltaTable.forName(spark, silver_products_table)
  delta_table_product.alias("target").merge(
    product_silver_table_df.alias("source"),
    "target.product_id = source.product_id"
  ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

# COMMAND ----------

display(spark.sql("select * from ecom_catalog.silver.products"))

# COMMAND ----------

order_bronze_table_df = spark.table("ecom_catalog.bronze.orders")
orders_today_file_name = f"orders_{file_date}.csv"
print(orders_today_file_name)
order_bronze_table_df = order_bronze_table_df.filter(col("source_file") == orders_today_file_name)

# COMMAND ----------

display(order_bronze_table_df)

# COMMAND ----------

order_silver_table_df = (
    order_bronze_table_df.withColumn("order_date", to_date(col("order_date")))
    .withColumn("silver_ingestion_timestamp", current_timestamp())
)
display(order_silver_table_df)



# COMMAND ----------

if not spark.catalog.tableExists(silver_orders_table):
  order_silver_table_df.write.mode("overwrite").format("delta").saveAsTable(silver_orders_table)
else:
  delta_table_order = DeltaTable.forName(spark, silver_orders_table)
  delta_table_order.alias("target").merge(
    order_silver_table_df.alias("source"),
    "target.order_id = source.order_id"
  ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

# COMMAND ----------

display(spark.sql("select * from ecom_catalog.silver.orders"))

# COMMAND ----------

order_items_bronze_table_df = spark.table("ecom_catalog.bronze.order_items")
order_items_today_file_name = f"order_items_{file_date}.csv"
print(order_items_today_file_name)
order_items_bronze_table_df = order_items_bronze_table_df.filter(col("source_file") == order_items_today_file_name)

# COMMAND ----------

display(order_items_bronze_table_df)

# COMMAND ----------

order_items_silver_table_df = (order_items_bronze_table_df.withColumn("silver_ingestion_timestamp", current_timestamp()))
display(order_items_silver_table_df)


# COMMAND ----------

if not spark.catalog.tableExists(silver_order_items_table):
  order_items_silver_table_df.write.mode("overwrite").format("delta").saveAsTable(silver_order_items_table)
else:
  delta_table_order_item = DeltaTable.forName(spark, silver_order_items_table)
  delta_table_order_item.alias("target").merge(
    order_items_silver_table_df.alias("source"),
    "target.order_item_id = source.order_item_id"
  ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

# COMMAND ----------

display(spark.sql("select * from ecom_catalog.silver.order_items"))

# COMMAND ----------

# MAGIC %sql
# MAGIC select 'customer_silver' as table_name, count(*) as record_count
# MAGIC from ecom_catalog.silver.customers
# MAGIC
# MAGIC union all
# MAGIC
# MAGIC select 'products_silver', count(*) 
# MAGIC from ecom_catalog.silver.products
# MAGIC
# MAGIC union all 
# MAGIC
# MAGIC select 'orders_silver', count(*) 
# MAGIC from ecom_catalog.silver.orders
# MAGIC
# MAGIC union all
# MAGIC
# MAGIC select 'order_items_silver', count(*) 
# MAGIC from ecom_catalog.silver.order_items
# MAGIC
# MAGIC union all
# MAGIC
# MAGIC select 'customer_bronze', count(*) 
# MAGIC from ecom_catalog.bronze.customers
# MAGIC
# MAGIC union all
# MAGIC
# MAGIC select 'products_bronze', count(*) 
# MAGIC from ecom_catalog.bronze.products
# MAGIC
# MAGIC union all 
# MAGIC
# MAGIC select 'orders_bronze', count(*) 
# MAGIC from ecom_catalog.bronze.orders
# MAGIC
# MAGIC union all
# MAGIC
# MAGIC select 'order_items_bronze', count(*) 
# MAGIC from ecom_catalog.bronze.order_items

# COMMAND ----------

display(spark.sql("select count(*), source_file from ecom_catalog.silver.customers group by source_file"))

# COMMAND ----------

