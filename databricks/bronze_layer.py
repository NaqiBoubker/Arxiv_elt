# Databricks notebook source
# DBTITLE 1,initialisation du spark session
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Bronze Layer").getOrCreate()

# COMMAND ----------

# DBTITLE 1,chargement de donnes et affichage du shema
df = spark.read.parquet("dbfs:/Volumes/workspace/arxiv/arxiv/output")

df.printSchema()

# COMMAND ----------

# DBTITLE 1,aperçue du donnes
df.show(5, truncate=False)

# COMMAND ----------

# DBTITLE 1,nombre de lignes
df.count()

# COMMAND ----------

# DBTITLE 1,Save Bronze Layer
df.write.mode("overwrite").parquet("dbfs:/Volumes/workspace/arxiv/arxiv/bronze")

# COMMAND ----------

# DBTITLE 1,Verify Bronze Laye
bronze_df = spark.read.parquet("dbfs:/Volumes/workspace/arxiv/arxiv/bronze")

bronze_df.show(5, truncate=False)
bronze_df.count()