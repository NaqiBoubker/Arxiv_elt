# Databricks notebook source
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Silver Layer").getOrCreate()
bronze_df = spark.read.parquet("dbfs:/Volumes/workspace/arxiv/arxiv/bronze")

# COMMAND ----------

# DBTITLE 1,Remove Duplicates
silver_df = bronze_df.dropDuplicates(["arxiv_id"])

# COMMAND ----------

# DBTITLE 1,Data Types
from pyspark.sql.functions import to_timestamp

silver_df = silver_df.withColumn("published_date", to_timestamp("published_date"))
silver_df = silver_df.withColumn("updated_date", to_timestamp("updated_date"))
silver_df = silver_df.withColumn("ingested_at", to_timestamp("ingested_at"))

# COMMAND ----------

# DBTITLE 1,Clean Text Columns
from pyspark.sql.functions import trim

silver_df = silver_df.withColumn("title", trim("title"))
silver_df = silver_df.withColumn("abstract", trim("abstract"))

# COMMAND ----------

from pyspark.sql.functions import year

silver_df = silver_df.withColumn("year", year("published_date"))

# COMMAND ----------

# DBTITLE 1,Normalize authors
from pyspark.sql.functions import explode

silver_df = silver_df.withColumn("author", explode("authors"))
silver_df.show(1, truncate=False)


# COMMAND ----------

silver_df.write.mode("overwrite").parquet("dbfs:/Volumes/workspace/arxiv/arxiv/silver")

# COMMAND ----------

silver_df = spark.read.parquet("dbfs:/Volumes/workspace/arxiv/arxiv/silver")

silver_df.show(5)
silver_df.printSchema()