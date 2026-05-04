# Databricks notebook source
# MAGIC %run ./framework

# COMMAND ----------

import json

# COMMAND ----------

dbutils.widgets.text("config_path", "")

# COMMAND ----------

config_path = dbutils.widgets.get("config_path")
if not config_path:
    raise ValueError("Missing required parameter: config_path")

conf = json.loads(dbutils.fs.head(config_path))

# COMMAND ----------

bronze = BronzeLayer(
    file_path=conf["file_path"],
    table_name=conf["base_table_name"]
)

bronze.write_bronze(
    mode=conf.get("write_mode", "overwrite")
)