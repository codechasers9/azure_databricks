# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS ecom_catalog.landing

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS ecom_catalog.bronze
# MAGIC MANAGED LOCATION 
# MAGIC 'abfss://ecom@dbtutorialextacct1.dfs.core.windows.net/bronze'

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS ecom_catalog.silver
# MAGIC MANAGED LOCATION 
# MAGIC 'abfss://ecom@dbtutorialextacct1.dfs.core.windows.net/silver'

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS ecom_catalog.gold
# MAGIC MANAGED LOCATION 
# MAGIC 'abfss://ecom@dbtutorialextacct1.dfs.core.windows.net/gold'

# COMMAND ----------

# MAGIC %sql
# MAGIC show schemas

# COMMAND ----------

# MAGIC %sql
# MAGIC select current_catalog()

# COMMAND ----------

# MAGIC %sql
# MAGIC use catalog ecom_catalog

# COMMAND ----------

# MAGIC %sql
# MAGIC show schemas

# COMMAND ----------

