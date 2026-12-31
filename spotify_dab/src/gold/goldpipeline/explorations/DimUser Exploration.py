# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Title
# MAGIC %md
# MAGIC # DimUser Exploration
# MAGIC
# MAGIC Example exploration of the silver source `azure_cat.silver.dimuser` and the SCD2 gold table `azure_cat.gold.dimuser` produced by the goldpipeline. Exploration notebooks are not part of the pipeline run.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM azure_cat.gold.dimuser
