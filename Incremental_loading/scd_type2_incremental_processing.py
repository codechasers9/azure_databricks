# Databricks notebook source
import config_scd2 as config
import importlib
importlib.reload(config)
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType
)

from pyspark.sql.functions import (
    col,
    current_timestamp,
    regexp_extract,
    to_date
)

# COMMAND ----------

customers_schema = StructType([

    StructField("customer_id", IntegerType(), True),
    StructField("first_name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("segment", StringType(), True)

])

# COMMAND ----------

customers_bronze_df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option(
        "cloudFiles.schemaLocation",
        config.customers_schema_location
    )
    .schema(customers_schema)
    .load(config.customers_path)
)

# COMMAND ----------

customers_bronze_df = (
    customers_bronze_df

    .withColumn(
        "ingestion_timestamp",
        current_timestamp()
    )

    .withColumn(
        "source_file",
        col("_metadata.file_name")
    )

    .withColumn(
        "source_date",
        to_date(
            regexp_extract(
                col("source_file"),
                r"customers_(\d{8})\.csv",
                1
            ),
            "yyyyMMdd"
        )
    )
)

# COMMAND ----------

bronze_query = (
    customers_bronze_df.writeStream

    .format("delta")

    .outputMode("append")

    .queryName("BRONZE_CUSTOMERS_SCD2")

    .option(
        "checkpointLocation",
        config.customers_checkpoint
    )

    .trigger(availableNow=True)

    .toTable(config.bronze_customers_table)
)

bronze_query.awaitTermination()

# COMMAND ----------

print("Landing Path:", config.customers_path)
print("Schema Location:", config.customers_schema_location)
print("Checkpoint:", config.customers_checkpoint)
print("Bronze Table:", config.bronze_customers_table)

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW VOLUMES IN ecom_catalog.landing;
# MAGIC

# COMMAND ----------

print(config.customers_path)

display(dbutils.fs.ls(config.customers_path))

# COMMAND ----------

display(
    spark.table(config.bronze_customers_table)
    .orderBy("source_date", "customer_id")
)

# COMMAND ----------

import config_scd2 as config

from delta.tables import DeltaTable

from pyspark.sql.functions import (
    col,
    lit,
    initcap,
    upper,
    trim,
    current_timestamp
)

# COMMAND ----------

customers_bronze_df = (
    spark.readStream
    .format("delta")
    .table(config.bronze_customers_table)
)

# COMMAND ----------

customer_silver_df = (
    customers_bronze_df

    .filter(col("customer_id").isNotNull())

    .filter(col("source_date").isNotNull())

    .withColumn(
        "first_name",
        initcap(trim(col("first_name")))
    )

    .withColumn(
        "city",
        initcap(trim(col("city")))
    )

    .withColumn(
        "segment",
        upper(trim(col("segment")))
    )

    .withColumn(
        "silver_ingestion_timestamp",
        current_timestamp()
    )
)

# COMMAND ----------

customer_scd2_df = (
    customer_silver_df

    .withColumn(
        "start_date",
        col("source_date")
    )

    .withColumn(
        "end_date",
        lit(None).cast("date")
    )

    .withColumn(
        "is_current",
        lit(True)
    )
)

# COMMAND ----------

(
    spark.createDataFrame([], customer_scd2_df.schema)
    .write
    .format("delta")
    .mode("ignore")
    .saveAsTable(config.silver_customers_scd2_table)
)

# COMMAND ----------

def merge_customers_scd2(batch_df, batch_id):

    batch_spark = batch_df.sparkSession

    table_name = config.silver_customers_scd2_table


    # Step 1: Remove duplicate customers
    batch_df = batch_df.dropDuplicates(["customer_id"])


    # Step 2: Read active customers from Silver
    current_df = (
        batch_spark.table(table_name)
        .filter(col("is_current") == True)
    )


    # Step 3: Define change detection condition
    change_condition = """
        NOT (
            source.first_name <=> target.first_name
            AND source.city <=> target.city
            AND source.segment <=> target.segment
        )
    """


    # Step 4: Identify changed customers
    changed_df = (
        batch_df.alias("source")
        .join(
            current_df.alias("target"),
            "customer_id",
            "inner"
        )
        .filter(change_condition)
        .filter(
            col("source.start_date") >
            col("target.start_date")
        )
        .select("source.*")
    )


    # Step 5: Prepare records for matching
    match_df = batch_df.withColumn(
        "merge_key",
        col("customer_id")
    )


    # Step 6: Prepare new versions of changed records
    insert_df = changed_df.withColumn(
        "merge_key",
        lit(None).cast("int")
    )


    # Step 7: Combine both DataFrames
    staged_df = match_df.unionByName(insert_df)


    # Step 8: Identify target Delta table
    delta_table = DeltaTable.forName(
        batch_spark,
        table_name
    )


    # Step 9: Perform SCD Type 2 MERGE
    (
        delta_table.alias("target")

        .merge(
            staged_df.alias("source"),
            """
            target.customer_id = source.merge_key
            AND target.is_current = true
            """
        )

        .whenMatchedUpdate(
            condition=f"""
                ({change_condition})
                AND source.start_date > target.start_date
            """,
            set={
                "is_current": "false",
                "end_date": "source.start_date"
            }
        )

        .whenNotMatchedInsertAll()

        .execute()
    )

    print(f"Batch {batch_id} completed", flush=True)

# COMMAND ----------

silver_scd2_query = (
    customer_scd2_df.writeStream

    .foreachBatch(merge_customers_scd2)

    .queryName("SILVER_CUSTOMERS_SCD2_INCREMENTAL")

    .outputMode("append")

    .option(
        "checkpointLocation",
        config.silver_customers_scd2_checkpoint
    )

    .trigger(availableNow=True)

    .start()
)

silver_scd2_query.awaitTermination()

# COMMAND ----------

display(
    spark.table(config.silver_customers_scd2_table)
    .orderBy("customer_id", "start_date")
)

# COMMAND ----------

