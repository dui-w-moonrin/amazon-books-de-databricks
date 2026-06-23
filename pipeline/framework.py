import re
from dataclasses import dataclass, field
from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


@dataclass
class BronzeLayer:
    spark: SparkSession
    file_path: str
    table_name: str
    table_name_bronze: str = field(init=False)

    def __post_init__(self) -> None:
        self.table_name_bronze = f"{self.table_name}_bronze"

    @staticmethod
    def to_snake_case(name: str) -> str:
        leading_underscores = "_" * (len(name) - len(name.lstrip("_")))
        core = name.lstrip("_")
        core = re.sub(r"(.)([A-Z][a-z]+)", r"\1_\2", core)
        core = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", core)
        core = re.sub(r"[^A-Za-z0-9]+", "_", core)
        core = re.sub(r"_+", "_", core)
        return leading_underscores + core.strip("_").lower()

    def read_from_raw(self) -> DataFrame:
        return self.spark.read.parquet(self.file_path)

    def build_snake_case_source_columns(self, df: DataFrame) -> list:
        return [F.col(f"`{column}`").alias(self.to_snake_case(column)) for column in df.columns]

    def read(self) -> DataFrame:
        raw_df = self.read_from_raw()
        return raw_df.select(
            *self.build_snake_case_source_columns(raw_df),
            F.current_date().alias("_load_dt"),
            F.current_timestamp().alias("_load_dttm"),
            F.col("_metadata.file_name").alias("_file_name"),
            F.col("_metadata.file_path").alias("_file_path"),
            F.col("_metadata.file_size").alias("_file_size"),
            F.col("_metadata.file_modification_time").alias("_file_modification_time"),
        )

    def write_bronze(self, mode: str = "overwrite") -> None:
        (
            self.read()
            .write.format("delta")
            .mode(mode)
            .option("overwriteSchema", "true")
            .saveAsTable(self.table_name_bronze)
        )


def get_reason(df: DataFrame) -> DataFrame:
    control_cols = [column for column in df.columns if column.startswith("_is_")]
    data_cols = [column for column in df.columns if column not in control_cols]

    if not control_cols:
        return df.limit(0).select(
            *[F.col(column) for column in data_cols],
            F.array().cast("array<string>").alias("reason"),
        )

    condition = reduce(lambda left, right: left | right, [F.col(column) for column in control_cols])
    return (
        df.filter(condition)
        .melt(
            ids=data_cols,
            values=control_cols,
            variableColumnName="reason",
            valueColumnName="status",
        )
        .filter(F.col("status"))
        .groupBy(*data_cols)
        .agg(F.collect_list("reason").alias("reason"))
    )


@dataclass
class SilverLayer:
    spark: SparkSession
    table_name: str
    schema_detail: dict[str, str]
    keys: list[str]

    def __post_init__(self) -> None:
        self.table_name_bronze = f"{self.table_name}_bronze"
        self.table_name_silver = f"{self.table_name}_silver"
        self.table_name_bad_records = f"{self.table_name}_bad_records"
        self.data_col = list(self.schema_detail)

    def read_from_bronze_sk(self) -> DataFrame:
        return self.spark.table(self.table_name_bronze).select(
            F.monotonically_increasing_id().alias("_sk"),
            *[F.col(column) for column in self.data_col],
        )

    def get_invalid_df(self, bronze_df: DataFrame) -> DataFrame:
        invalid_rules = {
            "double": r"^-?\d+(?:\.\d+)?$",
            "long": r"^-?\d+$",
            "date": r"^(?:\d{4}|\d{4}-(?:0[1-9]|1[0-2])|\d{4}-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12][0-9]|3[01]))$",
        }
        statements = {
            f"_is_{column}_invalid": F.coalesce(
                ~F.trim(F.col(column).cast("string")).rlike(invalid_rules[column_type]),
                F.lit(False),
            )
            for column, column_type in self.schema_detail.items()
            if column_type in invalid_rules
        }
        return get_reason(bronze_df.withColumns(statements))

    def get_key_null_df(self, bronze_df: DataFrame) -> DataFrame:
        statements = {f"_is_{column}_null": F.col(column).isNull() for column in self.keys}
        return get_reason(bronze_df.withColumns(statements))

    def get_duplicate_df(self, bronze_df: DataFrame, key_null_df: DataFrame) -> DataFrame:
        if not self.keys:
            return bronze_df.limit(0).withColumn("reason", F.array().cast("array<string>"))

        no_null_keys = bronze_df.join(key_null_df.select("_sk"), ["_sk"], "left_anti")
        row_duplicates = (
            no_null_keys
            .withColumn("rn", F.row_number().over(Window.partitionBy(*self.data_col).orderBy("_sk")))
            .filter(F.col("rn") > 1)
            .withColumn("reason", F.array(F.lit("_row_dup")))
            .drop("rn")
        )
        key_duplicates = (
            no_null_keys
            .join(row_duplicates.select("_sk"), ["_sk"], "left_anti")
            .withColumn("key_cnt", F.count("*").over(Window.partitionBy(*self.keys)))
            .filter(F.col("key_cnt") > 1)
            .withColumn("reason", F.array(F.lit("_key_dup")))
            .drop("key_cnt")
        )
        return row_duplicates.unionByName(key_duplicates)

    def union_bad_records(self, invalid_df: DataFrame, key_null_df: DataFrame, dup_df: DataFrame) -> DataFrame:
        return (
            invalid_df.unionByName(key_null_df)
            .unionByName(dup_df)
            .groupBy("_sk", *self.data_col)
            .agg(F.flatten(F.collect_list("reason")).alias("reason"))
        )

    def get_ready_silver_df(self, bronze_df: DataFrame, bad_records_df: DataFrame) -> DataFrame:
        ready_df = (
            bronze_df.join(bad_records_df.select("_sk"), ["_sk"], "left_anti")
            .select(
                F.xxhash64(F.col("title")).alias("book_id"),
                *[F.col(column).cast(column_type).alias(column) for column, column_type in self.schema_detail.items()],
                F.current_date().alias("load_dt"),
                F.current_timestamp().alias("load_dttm"),
            )
        )
        if "review_time" in self.data_col:
            return (
                ready_df
                .withColumn("review_timestamp", F.to_timestamp(F.from_unixtime(F.col("review_time"))))
                .withColumn("review_date", F.to_date(F.from_unixtime(F.col("review_time"))))
            )
        return ready_df

    def load_bad_rec_to_table(self, bad_records_df: DataFrame, mode: str = "overwrite") -> None:
        (
            bad_records_df.write.format("delta").mode(mode)
            .option("overwriteSchema", "true").saveAsTable(self.table_name_bad_records)
        )

    def write_silver(self, ready_silver_df: DataFrame, mode: str = "overwrite") -> None:
        (
            ready_silver_df.write.format("delta").mode(mode)
            .option("overwriteSchema", "true").saveAsTable(self.table_name_silver)
        )


def cross_check_book_relationship(books_data_df: DataFrame, books_rating_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    data_keys = books_data_df.select("book_id", "title").dropDuplicates(["book_id"])
    rating_keys = books_rating_df.select("book_id", "title").dropDuplicates(["book_id"])
    books_without_rating = (
        data_keys.join(rating_keys.select("book_id"), ["book_id"], "left_anti")
        .withColumn("issue_type", F.lit("book_without_review"))
    )
    ratings_without_book = (
        rating_keys.join(data_keys.select("book_id"), ["book_id"], "left_anti")
        .withColumn("issue_type", F.lit("review_without_book_metadata"))
    )
    return books_without_rating, ratings_without_book

