# Databricks notebook source
# DBTITLE 1,Autoreload
# MAGIC %load_ext autoreload
# MAGIC %autoreload 2

# COMMAND ----------

# DBTITLE 1,Imports
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

import os 
import sys

project_pth = os.path.join(os.getcwd(),'..','..')
sys.path.append(project_pth)

from utils.transformations import reusable

# COMMAND ----------

# DBTITLE 1,DimUser
# MAGIC %md
# MAGIC ## **DimUser**

# COMMAND ----------

# DBTITLE 1,Autoloader
# MAGIC %md
# MAGIC #### **AUTOLOADER**

# COMMAND ----------

# DBTITLE 1,Read DimUser
df_user = spark.readStream.format("cloudFiles")\
            .option("cloudFiles.format","parquet")\
            .option("cloudFiles.schemaLocation","abfss://silver@storagesudhanshuproject.dfs.core.windows.net/DimUser/checkpoint")\
            .option("schemaEvolutionMode","addNewColumns")\
            .load("abfss://bronze@storagesudhanshuproject.dfs.core.windows.net/DimUser")

# COMMAND ----------

# DBTITLE 1,Uppercase user_name
df_user = df_user.withColumn("user_name",upper(col("user_name")))

# COMMAND ----------

# DBTITLE 1,Clean DimUser
df_user_obj = reusable()

df_user = df_user_obj.dropColumns(df_user,['_rescued_data'])
df_user = df_user.dropDuplicates(['user_id'])

# COMMAND ----------

# DBTITLE 1,Write DimUser
df_user.writeStream.format("delta")\
            .outputMode("append")\
            .option("checkpointLocation","abfss://silver@storagesudhanshuproject.dfs.core.windows.net/DimUser/chekpoint")\
            .trigger(once=True)\
            .option("path","abfss://silver@storagesudhanshuproject.dfs.core.windows.net/DimUser/data")\
            .toTable("azure_cat.silver.DimUser")

# COMMAND ----------

# DBTITLE 1,DimArtist
# MAGIC %md
# MAGIC ## **DimArtist**

# COMMAND ----------

# DBTITLE 1,Read DimArtist
df_art = spark.readStream.format("cloudFiles")\
            .option("cloudFiles.format","parquet")\
            .option("cloudFiles.schemaLocation","abfss://silver@storagesudhanshuproject.dfs.core.windows.net/DimArt/chekpoint")\
            .option("schemaEvolutionMode","addNewColumns")\
            .load("abfss://bronze@storagesudhanshuproject.dfs.core.windows.net/DimArtist")

# COMMAND ----------

# DBTITLE 1,Clean DimArtist
df_art_obj = reusable()

df_art = df_art_obj.dropColumns(df_art,['_rescued_data'])
df_art = df_art.dropDuplicates(['artist_id'])

# COMMAND ----------

# DBTITLE 1,Write DimArtist
df_art.writeStream.format("delta")\
            .outputMode("append")\
            .option("checkpointLocation","abfss://silver@storagesudhanshuproject.dfs.core.windows.net/DimArt/chekpoint")\
            .trigger(once=True)\
            .option("path","abfss://silver@storagesudhanshuproject.dfs.core.windows.net/DimArt/data")\
            .toTable("azure_cat.silver.DimArtist")

# COMMAND ----------

# DBTITLE 1,DimTrack
# MAGIC %md
# MAGIC ## **DimTrack**

# COMMAND ----------

# DBTITLE 1,Read DimTrack
df_track = spark.readStream.format("cloudFiles")\
            .option("cloudFiles.format","parquet")\
            .option("cloudFiles.schemaLocation","abfss://silver@storagesudhanshuproject.dfs.core.windows.net/DimTrack/chekpoint")\
            .option("schemaEvolutionMode","addNewColumns")\
            .load("abfss://bronze@storagesudhanshuproject.dfs.core.windows.net/DimTrack")

# COMMAND ----------

# DBTITLE 1,Transform DimTrack
df_track = df_track.withColumn("durationFlag",when(col('duration_sec')<150,"low")\
                                            .when(col('duration_sec')<300,"medium")\
                                            .otherwise("high"))

df_track = df_track.withColumn("track_name",regexp_replace(col('track_name'),'-',' '))

df_track = reusable().dropColumns(df_track,['_rescued_data'])

# COMMAND ----------

# DBTITLE 1,Write DimTrack
df_track.writeStream.format("delta")\
            .outputMode("append")\
            .option("checkpointLocation","abfss://silver@storagesudhanshuproject.dfs.core.windows.net/DimTrack/chekpoint")\
            .trigger(once=True)\
            .option("path","abfss://silver@storagesudhanshuproject.dfs.core.windows.net/DimTrack/data")\
            .toTable("azure_cat.silver.DimTrack")

# COMMAND ----------

# DBTITLE 1,DimDate
# MAGIC %md
# MAGIC ## **DimDate**

# COMMAND ----------

# DBTITLE 1,Read DimDate
df_date = spark.readStream.format("cloudFiles")\
            .option("cloudFiles.format","parquet")\
            .option("cloudFiles.schemaLocation","abfss://silver@storagesudhanshuproject.dfs.core.windows.net/DimDate/chekpoint")\
            .option("schemaEvolutionMode","addNewColumns")\
            .load("abfss://bronze@storagesudhanshuproject.dfs.core.windows.net/DimDate")

# COMMAND ----------

# DBTITLE 1,Write DimDate
df_date = reusable().dropColumns(df_date,['_rescued_data'])

df_date.writeStream.format("delta")\
            .outputMode("append")\
            .option("checkpointLocation","abfss://silver@storagesudhanshuproject.dfs.core.windows.net/DimDate/chekpoint")\
            .trigger(once=True)\
            .option("path","abfss://silver@storagesudhanshuproject.dfs.core.windows.net/DimDate/data")\
            .toTable("azure_cat.silver.DimDate")

# COMMAND ----------

# DBTITLE 1,FactStream
# MAGIC %md
# MAGIC ## **FactStream**

# COMMAND ----------

# DBTITLE 1,Read FactStream
df_fact = spark.readStream.format("cloudFiles")\
            .option("cloudFiles.format","parquet")\
            .option("cloudFiles.schemaLocation","abfss://silver@storagesudhanshuproject.dfs.core.windows.net/FactStream/chekpoint")\
            .option("schemaEvolutionMode","addNewColumns")\
            .load("abfss://bronze@storagesudhanshuproject.dfs.core.windows.net/FactStream")

# COMMAND ----------

# DBTITLE 1,Write FactStream
df_fact = reusable().dropColumns(df_fact,['_rescued_data'])

df_fact.writeStream.format("delta")\
            .outputMode("append")\
            .option("checkpointLocation","abfss://silver@storagesudhanshuproject.dfs.core.windows.net/FactStream/chekpoint")\
            .trigger(once=True)\
            .option("path","abfss://silver@storagesudhanshuproject.dfs.core.windows.net/FactStream/data")\
            .toTable("azure_cat.silver.FactStream")