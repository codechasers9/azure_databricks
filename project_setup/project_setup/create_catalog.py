# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS ecom_catalog
# MAGIC MANAGED LOCATION 'abfss://ecom@dbtutorialextacct1.dfs.core.windows.net';

# COMMAND ----------

# MAGIC %sql
# MAGIC show catalogs

# COMMAND ----------

