# Databricks notebook source
spark

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE EXTERNAL LOCATION IF NOT EXISTS dbtutorialextacct1_ecom
# MAGIC     URL 'abfss://ecom@dbtutorialextacct1.dfs.core.windows.net'
# MAGIC     WITH (STORAGE CREDENTIAL `dbtutorial-sc`)

# COMMAND ----------

# MAGIC %fs ls 'abfss://ecom@dbtutorialextacct1.dfs.core.windows.net'

# COMMAND ----------

# MAGIC %fs ls 'abfss://ecom@dbtutorialextacct1.dfs.core.windows.net/landing/'
# MAGIC

# COMMAND ----------

