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

s = SilverLayer(
    table_name=conf["base_table_name"],
    schema_detail=conf["schema_detail"],
    keys=conf.get("keys", [])
)

# COMMAND ----------

bronze_df = s.read_from_bronze_sk()

invalid_df = s.get_invalid_df(bronze_df)

empty_bad_records_df = bronze_df.limit(0).select(
    *[F.col(c) for c in bronze_df.columns],
    F.array().cast("array<string>").alias("reason")
)

if conf.get("enable_key_check", True) and len(conf.get("keys", [])) > 0:
    key_null_df = s.get_key_null_df(bronze_df)
else:
    key_null_df = empty_bad_records_df

if conf.get("enable_duplicate_check", True) and len(conf.get("keys", [])) > 0:
    dup_df = s.get_duplicate_df(bronze_df, key_null_df)
else:
    dup_df = empty_bad_records_df

bad_records_df = s.union_bad_records(
    invalid_df,
    key_null_df,
    dup_df
)

ready_silver_df = s.get_ready_silver_df(
    bronze_df,
    bad_records_df
)

s.load_bad_rec_to_table(
    bad_records_df,
    mode=conf.get("write_mode", "overwrite")
)

s.write_silver(
    ready_silver_df,
    mode=conf.get("write_mode", "overwrite")
)