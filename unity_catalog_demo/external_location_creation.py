# Databricks notebook source
# MAGIC %sql
# MAGIC select current_metastore()

# COMMAND ----------

# MAGIC %fs ls 'abfss://demo@dbtutorialextacct1.dfs.core.windows.net'
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE EXTERNAL LOCATION IF NOT EXISTS dbtutorialextacct1_demo
# MAGIC     URL 'abfss://demo@dbtutorialextacct1.dfs.core.windows.net'
# MAGIC     WITH (STORAGE CREDENTIAL `dbtutorial-sc`)
# MAGIC     

# COMMAND ----------

