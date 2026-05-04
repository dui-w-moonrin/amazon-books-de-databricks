# Databricks notebook source
import re
from dataclasses import dataclass, field
from functools import reduce

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

@dataclass
class BronzeLayer:
    """
    BronzeLayer handles ingestion and transformation of raw data files into a Delta bronze table.

    Attributes:
        file_path (str): Path to the raw data file.
        table_name (str): Base name for the Delta table.
        table_name_bronze (str): Name of the bronze Delta table, set during initialization.

    Methods:
        to_snake_case(name: str) -> str:
            Converts a string to snake_case format.

        read_from_raw() -> DataFrame:
            Reads the raw parquet file from the specified file path.

        build_snake_case_source_columns(df: DataFrame) -> list:
            Returns a list of columns from the DataFrame with snake_case aliases.

        read() -> DataFrame:
            Reads and transforms the raw data, adding metadata columns.

        write_bronze(mode: str = "overwrite") -> None:
            Writes the transformed DataFrame to the bronze Delta table.
    """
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
        return spark.read.parquet(self.file_path)

    def build_snake_case_source_columns(self, df: DataFrame) -> list:
        return [
            F.col(f"`{c}`").alias(self.to_snake_case(c))
            for c in df.columns
        ]

    def read(self) -> DataFrame:
        raw_df = self.read_from_raw()
        snake_case_source_cols = self.build_snake_case_source_columns(raw_df)

        return (
            raw_df
            .select(
                *snake_case_source_cols,
                F.current_date().alias("_load_dt"),
                F.current_timestamp().alias("_load_dttm"),
                F.col("_metadata.file_name").alias("_file_name"),
                F.col("_metadata.file_path").alias("_file_path"),
                F.col("_metadata.file_size").alias("_file_size"),
                F.col("_metadata.file_modification_time").alias("_file_modification_time")
            )
        )

    def write_bronze(self, mode: str = "overwrite") -> None:
        bronze_df = self.read()

        (
            bronze_df
            .write
            .format("delta")
            .mode(mode)
            .option("overwriteSchema", "true")
            .saveAsTable(self.table_name_bronze)
        )

        print(f"Bronze table written successfully: {self.table_name_bronze}")

# COMMAND ----------

def get_reason(df: DataFrame) -> DataFrame:
    control_cols = [
        c for c in df.columns
        if c.startswith("_is_")
    ]

    data_cols = [
        c for c in df.columns
        if c not in control_cols
    ]

    if not control_cols:
        return (
            df.limit(0)
            .select(
                *[F.col(c) for c in data_cols],
                F.array().cast("array<string>").alias("reason")
            )
        )

    condition = reduce(
        lambda a, b: a | b,
        [F.col(c) == F.lit(True) for c in control_cols]
    )

    return (
        df
        .filter(condition)
        .melt(
            ids=data_cols,
            values=control_cols,
            variableColumnName="reason",
            valueColumnName="status"
        )
        .filter(F.col("status") == F.lit(True))
        .groupBy(*data_cols)
        .agg(F.collect_list("reason").alias("reason"))
    )

# COMMAND ----------

@dataclass
class SilverLayer:
    """
    SilverLayer processes bronze Delta tables to produce clean, validated silver tables.

    Attributes:
        table_name (str): Base name for the Delta table.
        schema_detail (dict[str, str]): Mapping of column names to their data types.
        keys (list[str]): List of key columns for deduplication and null checks.

    Methods:
        __post_init__():
            Initializes table names and data columns.

        read_from_bronze_sk() -> DataFrame:
            Reads bronze table and adds a surrogate key (_sk).

        get_invalid_df(bronze_df: DataFrame) -> DataFrame:
            Identifies records with invalid data types based on schema_detail.

        get_key_null_df(bronze_df: DataFrame) -> DataFrame:
            Identifies records with null key columns.

        get_duplicate_df(bronze_df: DataFrame, key_null_df: DataFrame) -> DataFrame:
            Identifies duplicate rows and key duplicates.

        union_bad_records(invalid_df: DataFrame, key_null_df: DataFrame, dup_df: DataFrame) -> DataFrame:
            Combines all bad records and aggregates reasons.

        get_ready_silver_df(bronze_df: DataFrame, bad_records_df: DataFrame) -> DataFrame:
            Produces validated silver DataFrame, casting columns and adding metadata.

        load_bad_rec_to_table(bad_records_df: DataFrame, mode: str = "overwrite") -> None:
            Writes bad records to a Delta table.

        write_silver(ready_silver_df: DataFrame, mode: str = "overwrite") -> None:
            Writes the silver DataFrame to a Delta table.
    """
    table_name: str
    schema_detail: dict[str, str]
    keys: list[str]

    def __post_init__(self) -> None:
        self.table_name_bronze = f"{self.table_name}_bronze"
        self.table_name_silver = f"{self.table_name}_silver"
        self.table_name_bad_records = f"{self.table_name}_bad_records"
        self.data_col = list(self.schema_detail.keys())

    def read_from_bronze_sk(self) -> DataFrame:
        return (
            spark.table(self.table_name_bronze)
            .select(
                F.monotonically_increasing_id().alias("_sk"),
                *[F.col(c) for c in self.data_col]
            )
        )      

    def get_invalid_df(self, bronze_df: DataFrame) -> DataFrame:
        invalid_rules = {
            "double": r"^-?\d+(?:\.\d+)?$",
            "long": r"^-?\d+$",
            "date": r"^(?:\d{4}|\d{4}-(?:0[1-9]|1[0-2])|\d{4}-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12][0-9]|3[01]))$"
        }

        invalid_statement = {
            f"_is_{col_name}_invalid": F.coalesce(
                ~F.trim(F.col(col_name).cast("string")).rlike(invalid_rules[col_type]),
                F.lit(False)
            )
            for col_name, col_type in self.schema_detail.items()
            if col_type in invalid_rules
        }

        return (
            bronze_df
            .withColumns(invalid_statement)
            .transform(get_reason)
        )

    def get_key_null_df(self, bronze_df: DataFrame) -> DataFrame:
        key_null_statement = {
            f'_is_{col_name}_null': F.col(col_name).isNull()
            for col_name in self.keys
        }

        return (
            bronze_df
            .withColumns(key_null_statement)
            .transform(get_reason)
        )

    def get_duplicate_df(self, bronze_df: DataFrame, key_null_df: DataFrame) -> DataFrame:
        partition_by_all = Window.partitionBy(*self.data_col).orderBy("_sk")
        partition_by_key = Window.partitionBy(*self.keys)

        bronze_key_not_null_df = bronze_df.join(
            key_null_df.select("_sk"),
            ["_sk"],
            "left_anti"
        )

        row_duplicated_df = (
            bronze_key_not_null_df
            .withColumn("rn", F.row_number().over(partition_by_all))
            .filter(F.col("rn") > 1)
            .withColumn("reason", F.array(F.lit("_row_dup")))
            .drop("rn")
        )

        key_duplicated_df = (
            bronze_key_not_null_df
            .join(row_duplicated_df.select("_sk"), ["_sk"], "left_anti")
            .withColumn("key_cnt", F.count("*").over(partition_by_key))
            .filter(F.col("key_cnt") > 1)
            .withColumn("reason", F.array(F.lit("_key_dup")))
            .drop("key_cnt")
        )

        return row_duplicated_df.unionByName(key_duplicated_df)

    def union_bad_records(
        self,
        invalid_df: DataFrame,
        key_null_df: DataFrame,
        dup_df: DataFrame
    ) -> DataFrame:
        return (
            invalid_df
            .unionByName(key_null_df)
            .unionByName(dup_df)
            .groupBy("_sk", *self.data_col)
            .agg(F.flatten(F.collect_list("reason")).alias("reason"))
        )

    def get_ready_silver_df(self, bronze_df: DataFrame, bad_records_df: DataFrame) -> DataFrame:
        cast_statement = [
            F.col(col_name).cast(col_type).alias(col_name)
            for col_name, col_type in self.schema_detail.items()
        ]

        ready_df = (
            bronze_df
            .join(bad_records_df, ["_sk"], "left_anti")
            .select(
                F.xxhash64(F.col("title")).alias("book_id"),
                *cast_statement,
                F.current_date().alias("load_dt"),
                F.current_timestamp().alias("load_dttm")
            )
        )

        if "review_time" in self.data_col:
            ready_df = (
                ready_df
                .withColumn(
                    "review_timestamp",
                    F.to_timestamp(F.from_unixtime(F.col("review_time")))
                )
                .withColumn(
                    "review_date",
                    F.to_date(F.from_unixtime(F.col("review_time")))
                )
            )

        return ready_df

    def load_bad_rec_to_table(self, bad_records_df: DataFrame, mode: str = "overwrite") -> None:
        (
            bad_records_df
            .write
            .format("delta")
            .mode(mode)
            .option("overwriteSchema", "true")
            .saveAsTable(self.table_name_bad_records)
        )

        print(f"Bad records table written successfully: {self.table_name_bad_records}")

    def write_silver(self, ready_silver_df: DataFrame, mode: str = "overwrite") -> None:
        (
            ready_silver_df
            .write
            .format("delta")
            .mode(mode)
            .option("overwriteSchema", "true")
            .saveAsTable(self.table_name_silver)
        )

        print(f"Silver table written successfully: {self.table_name_silver}")

# COMMAND ----------

def cross_check_book_relationship(books_data_df: DataFrame, books_rating_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    books_data_keys_df = (
        books_data_df
        .select("book_id", "title")
        .dropDuplicates(["book_id"])
    )

    books_rating_keys_df = (
        books_rating_df
        .select("book_id", "title")
        .dropDuplicates(["book_id"])
    )

    books_data_without_rating_df = (
        books_data_keys_df
        .join(
            books_rating_keys_df.select("book_id"),
            ["book_id"],
            "left_anti"
        )
        .withColumn("issue_type", F.lit("book_without_review"))
    )

    books_rating_without_data_df = (
        books_rating_keys_df
        .join(
            books_data_keys_df.select("book_id"),
            ["book_id"],
            "left_anti"
        )
        .withColumn("issue_type", F.lit("review_without_book_metadata"))
    )

    return books_data_without_rating_df, books_rating_without_data_df