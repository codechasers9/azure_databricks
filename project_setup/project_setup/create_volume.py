# Databricks notebook source
# MAGIC %sql
# MAGIC create external volume if not exists ecom_catalog.landing.files
# MAGIC location 'abfss://ecom@dbtutorialextacct1.dfs.core.windows.net/landing'

# COMMAND ----------

# MAGIC %fs ls '/Volumes/ecom_catalog/landing/files'

# COMMAND ----------

