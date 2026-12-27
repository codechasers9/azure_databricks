# Databricks notebook source
display(
    dbutils.fs.ls(
        "/Volumes/ecom_catalog/landing/files/incremental/"
    )
)

# COMMAND ----------

# MAGIC %sql
# MAGIC create volume if not exists ecom_catalog.bronze.autoloader_state

# COMMAND ----------

import config_auto_loader as config

# COMMAND ----------

print(config.bronze_checkpoint)

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime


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

#customer_df
customers_df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format","csv")
    .option("header","true")
    .option("cloudFiles.schemaLocation",config.customers_schema_location)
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

#bronze_query
bronze_query = (
customers_bronze_df.writeStream
.format("delta")
.outputMode("append")
.option("checkpointLocation",config.bronze_checkpoint)
.trigger(availableNow=True)
.toTable(config.bronze_customers_table)
)

bronze_query.awaitTermination()

# COMMAND ----------

display(spark.sql("select * from ecom_catalog.bronze.customers"))

# COMMAND ----------

customer_bronze_table_df = (
    spark.readStream
    .table(config.bronze_customers_table)
)

# COMMAND ----------

customer_silver_df = (
    customer_bronze_table_df
    .withColumn("first_name", initcap(col("first_name")))
    .withColumn("last_name", initcap(col("last_name")))
    .withColumn("email", lower(col("email")))
    .withColumn("signup_date", to_date(col("signup_date")))
    .withColumn("segment", upper(col("segment")))
    .withColumn("silver_ingestion_timestamp", current_timestamp())
)

# COMMAND ----------

#empty table
(spark.createDataFrame([],customer_silver_df.schema)
 .write
 .format("delta")
 .mode("ignore")
 .saveAsTable(config.silver_customers_table)
)

# COMMAND ----------


from delta.tables import DeltaTable
def merge_customers(batch_df,batch_id):
    batch_df = batch_df.dropDuplicates(["customer_id"])
    delta_table = DeltaTable.forName(spark, config.silver_customers_table)
    (
        delta_table.alias("target")
        .merge(batch_df.alias("source"),"target.customer_id = source.customer_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )



# COMMAND ----------

#silver_query
sliver_query = (
    customer_silver_df.writeStream
    .foreachBatch(merge_customers)
    .option("checkpointLocation",config.silver_checkpoint)
    .trigger(availableNow=True)
    .outputMode("append")
    .start()
) 

# COMMAND ----------

display(spark.sql("select * from ecom_catalog.silver.customers"))

# COMMAND ----------

