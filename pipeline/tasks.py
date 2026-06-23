from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline.framework import BronzeLayer, SilverLayer


def _table(spark: SparkSession, name: str) -> DataFrame:
    return spark.table(name)


def run_bronze(spark: SparkSession, conf: dict) -> None:
    BronzeLayer(spark, conf["file_path"], conf["base_table_name"]).write_bronze(conf.get("write_mode", "overwrite"))


def run_silver(spark: SparkSession, conf: dict) -> None:
    layer = SilverLayer(spark, conf["base_table_name"], conf["schema_detail"], conf.get("keys", []))
    bronze_df = layer.read_from_bronze_sk()
    invalid_df = layer.get_invalid_df(bronze_df)
    empty_bad = bronze_df.limit(0).select(*bronze_df.columns, F.array().cast("array<string>").alias("reason"))
    if conf.get("enable_key_check", True) and conf.get("keys", []):
        key_null_df = layer.get_key_null_df(bronze_df)
    else:
        key_null_df = empty_bad
    if conf.get("enable_duplicate_check", True) and conf.get("keys", []):
        duplicate_df = layer.get_duplicate_df(bronze_df, key_null_df)
    else:
        duplicate_df = empty_bad
    bad_records = layer.union_bad_records(invalid_df, key_null_df, duplicate_df)
    ready = layer.get_ready_silver_df(bronze_df, bad_records)
    layer.load_bad_rec_to_table(bad_records, conf.get("write_mode", "overwrite"))
    layer.write_silver(ready, conf.get("write_mode", "overwrite"))


def run_cross_check(spark: SparkSession, conf: dict) -> None:
    key = conf.get("join_key", "book_id")
    data = _table(spark, conf["books_data_silver_table"]).select(key, "title").dropDuplicates([key])
    ratings = _table(spark, conf["books_rating_silver_table"]).select(key, "title").dropDuplicates([key])
    mode = conf.get("write_mode", "overwrite")
    (
        data.join(ratings.select(key), [key], "left_anti")
        .withColumn("issue_type", F.lit("book_without_review"))
        .write.format("delta").mode(mode).option("overwriteSchema", "true")
        .saveAsTable(conf["qc_books_data_without_rating_table"])
    )
    (
        ratings.join(data.select(key), [key], "left_anti")
        .withColumn("issue_type", F.lit("review_without_book_metadata"))
        .write.format("delta").mode(mode).option("overwriteSchema", "true")
        .saveAsTable(conf["qc_books_rating_without_books_data_table"])
    )


def apply_filters(df: DataFrame, filters: list[dict]) -> DataFrame:
    for rule in filters:
        if rule["condition"] == "is_not_null":
            df = df.filter(F.col(rule["column"]).isNotNull())
        elif rule["condition"] == "is_null":
            df = df.filter(F.col(rule["column"]).isNull())
        else:
            raise ValueError(f"Unsupported filter condition: {rule['condition']}")
    return df


def build_serving_table(spark: SparkSession, serving_cfg: dict) -> DataFrame:
    source_table = serving_cfg["source_table"]
    select_columns = serving_cfg["select_columns"]
    df = apply_filters(_table(spark, source_table), serving_cfg.get("filters", []))
    missing = [column for column in select_columns if column not in df.columns]
    if missing:
        raise ValueError(f"Missing columns in {source_table}: {missing}. Available columns: {df.columns}")
    df = df.select(*select_columns)
    if serving_cfg.get("deduplicate_on", []):
        df = df.dropDuplicates(serving_cfg["deduplicate_on"])
    return df


def write_delta_table(df: DataFrame, output_table: str, mode: str) -> None:
    df.write.format("delta").mode(mode).option("overwriteSchema", "true").saveAsTable(output_table)


def run_gold(spark: SparkSession, conf: dict) -> None:
    mode = conf.get("write_mode", "overwrite")
    for serving_cfg in conf["serving_tables"]:
        output = serving_cfg["output_table"]
        write_delta_table(build_serving_table(spark, serving_cfg), output, mode)

