# Databricks notebook source
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()


silver_df = spark.read.parquet("dbfs:/Volumes/workspace/arxiv/arxiv/silver")


# COMMAND ----------

# DBTITLE 1,Papers per Year
from pyspark.sql.functions import count

papers_per_year = (
    silver_df.groupBy("year")
      .agg(count("*").alias("num_papers"))
      .orderBy("year")
)

papers_per_year.show()

# COMMAND ----------

display(papers_per_year)

# COMMAND ----------

papers_per_year.write.mode("overwrite").parquet("dbfs:/Volumes/workspace/arxiv/arxiv/gold/papers_per_year")

# COMMAND ----------

# DBTITLE 1,Papers per Category
from pyspark.sql.functions import explode

df_cat = silver_df.withColumn("category", explode("categories"))

papers_per_category = (
    df_cat.groupBy("category")
          .agg(count("*").alias("num_papers"))
          .orderBy("num_papers", ascending=False)
          .limit(5)
)

papers_per_category.show()

# COMMAND ----------

display(papers_per_category)

# COMMAND ----------

papers_per_category.write.mode("overwrite").parquet("dbfs:/Volumes/workspace/arxiv/arxiv/gold/papers_per_category")

# COMMAND ----------

# DBTITLE 1,top 3 authors
top_authors = (
    silver_df.groupBy("author")
      .agg(count("*").alias("num_papers"))
      .orderBy("num_papers", ascending=False)
      .limit(3)
)

top_authors.show(10)

# COMMAND ----------

top_authors.write.mode("overwrite").parquet("dbfs:/Volumes/workspace/arxiv/arxiv/gold/top_authors")

# COMMAND ----------

# DBTITLE 1,Research Trend Detection (FASTEST GROWING FIELDS)
from pyspark.sql.functions import explode, count, lag, col
from pyspark.sql.window import Window

# target categories
target_categories = ["cs.LG", "cs.AI", "cs.CV", "cs.CL", "stat.ML"]

# explode categories
df_cat = silver_df.withColumn("category", explode("categories"))

# filter only selected categories
df_cat_filtered = df_cat.filter(col("category").isin(target_categories))

# papers per category per year
cat_year = (
    df_cat_filtered.groupBy("category", "year")
                   .agg(count("*").alias("num_papers"))
)

# window for previous year
window = Window.partitionBy("category").orderBy("year")

# growth calculation
cat_growth = (
    cat_year.withColumn("prev_year", lag("num_papers").over(window))
            .withColumn(
                "growth_rate",
                (col("num_papers") - col("prev_year")) / col("prev_year")
            )
)

# optional: remove nulls (first year has no previous year)
cat_growth = cat_growth.filter(col("growth_rate").isNotNull())

# top growing fields
top_growth = cat_growth.orderBy(col("growth_rate").desc())

top_growth.show()

# COMMAND ----------

display(top_growth)

# COMMAND ----------

top_growth.write.mode("overwrite").parquet("dbfs:/Volumes/workspace/arxiv/arxiv/gold/category_growth")

# COMMAND ----------

# DBTITLE 1,Who are the most influential researchers?

from pyspark.sql.functions import count, col, sum as _sum


# Step 1: Count number of authors per paper
author_counts = (
    silver_df.groupBy("arxiv_id")
      .agg(count("author").alias("num_authors"))
)

# Step 2: Join back to main dataframe
df_joined = silver_df.join(author_counts, on="arxiv_id", how="left")

# Step 3: Assign fractional score (1 / number of authors)
df_scored = df_joined.withColumn(
    "paper_score",
    1 / col("num_authors")
)

# Step 4: Aggregate per author
author_influence = (
    df_scored.groupBy("author")
             .agg(_sum("paper_score").alias("influence_score"))
             .orderBy(col("influence_score").desc())
)

# Step 5: Show results
author_influence.show(10, truncate=False)




# COMMAND ----------

display(author_influence.limit(4))

# COMMAND ----------

papers_per_year.printSchema()
papers_per_category.printSchema()
top_growth.printSchema()
author_influence.printSchema()

# COMMAND ----------

# Step 6: Save Gold layer
author_influence.write.mode("overwrite").parquet(
    "dbfs:/Volumes/workspace/arxiv/arxiv/gold/author_influence_fractional"
)
