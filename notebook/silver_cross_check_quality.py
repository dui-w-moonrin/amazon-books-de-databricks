# Databricks notebook source
# MAGIC %run ./framework

# COMMAND ----------

import json
from pyspark.sql import functions as F

# COMMAND ----------

dbutils.widgets.text("config_path", "")

# COMMAND ----------

config_path = dbutils.widgets.get("config_path")
if not config_path:
    raise ValueError("Missing required parameter: config_path")

conf = json.loads(dbutils.fs.head(config_path))

# COMMAND ----------

books_data_df = spark.table(conf["books_data_silver_table"])
books_rating_df = spark.table(conf["books_rating_silver_table"])

join_key = conf.get("join_key", "book_id")

books_data_keys_df = (
    books_data_df
    .select(join_key, "title")
    .dropDuplicates([join_key])
)

books_rating_keys_df = (
    books_rating_df
    .select(join_key, "title")
    .dropDuplicates([join_key])
)

books_data_without_rating_df = (
    books_data_keys_df
    .join(
        books_rating_keys_df.select(join_key),
        [join_key],
        "left_anti"
    )
    .withColumn("issue_type", F.lit("book_without_review"))
)

books_rating_without_data_df = (
    books_rating_keys_df
    .join(
        books_data_keys_df.select(join_key),
        [join_key],
        "left_anti"
    )
    .withColumn("issue_type", F.lit("review_without_book_metadata"))
)

books_data_without_rating_df.write.format("delta").mode(
    conf.get("write_mode", "overwrite")
).option("overwriteSchema", "true").saveAsTable(
    conf["qc_books_data_without_rating_table"]
)

books_rating_without_data_df.write.format("delta").mode(
    conf.get("write_mode", "overwrite")
).option("overwriteSchema", "true").saveAsTable(
    conf["qc_books_rating_without_books_data_table"]
)