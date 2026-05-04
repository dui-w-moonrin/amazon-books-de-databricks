# Databricks notebook source
import json
from functools import reduce

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# COMMAND ----------

dbutils.widgets.text("config_path", "")

# COMMAND ----------

config_path = dbutils.widgets.get("config_path")

if not config_path:
    raise ValueError("Missing required parameter: config_path")

conf = json.loads(dbutils.fs.head(config_path))

# COMMAND ----------

def apply_filters(df: DataFrame, filters: list[dict]) -> DataFrame:
    for rule in filters:
        column = rule["column"]
        condition = rule["condition"]

        if condition == "is_not_null":
            df = df.filter(F.col(column).isNotNull())
        elif condition == "is_null":
            df = df.filter(F.col(column).isNull())
        else:
            raise ValueError(f"Unsupported filter condition: {condition}")

    return df


def build_serving_table(serving_cfg: dict) -> DataFrame:
    source_table = serving_cfg["source_table"]
    select_columns = serving_cfg["select_columns"]

    df = spark.table(source_table)

    df = apply_filters(
        df=df,
        filters=serving_cfg.get("filters", [])
    )

    missing_cols = [c for c in select_columns if c not in df.columns]
    if missing_cols:
        raise ValueError(
            f"Missing columns in {source_table}: {missing_cols}. "
            f"Available columns: {df.columns}"
        )

    df = df.select(*select_columns)

    deduplicate_on = serving_cfg.get("deduplicate_on", [])
    if deduplicate_on:
        df = df.dropDuplicates(deduplicate_on)

    return df


def write_delta_table(df: DataFrame, output_table: str, mode: str) -> None:
    (
        df.write
        .format("delta")
        .mode(mode)
        .option("overwriteSchema", "true")
        .saveAsTable(output_table)
    )

    print(f"Gold serving table written successfully: {output_table}")
    print(f"row_count={df.count()}")
    print(f"columns={', '.join(df.columns)}")

# COMMAND ----------

write_mode = conf.get("write_mode", "overwrite")

for serving_cfg in conf["serving_tables"]:
    output_table = serving_cfg["output_table"]

    output_df = build_serving_table(serving_cfg)

    write_delta_table(
        df=output_df,
        output_table=output_table,
        mode=write_mode
    )