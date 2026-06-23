from unittest.mock import MagicMock

from pipeline.framework import BronzeLayer, SilverLayer, cross_check_book_relationship, get_reason
from pyspark.sql import functions as F


def test_to_snake_case_preserves_leading_underscore():
    assert BronzeLayer.to_snake_case("_Review Time!") == "_review_time"


def test_invalid_double_is_quarantined(spark):
    layer = SilverLayer(spark, "books", {"title": "string", "price": "double"}, ["title"])
    source = spark.createDataFrame([("A", "bad", 1)], ["title", "price", "_sk"])

    assert layer.get_invalid_df(source).select("reason").first()[0] == ["_is_price_invalid"]


def test_review_time_enriches_timestamp_and_date(spark):
    layer = SilverLayer(spark, "reviews", {"title": "string", "review_time": "long"}, [])
    source = spark.createDataFrame([("A", "0", 1)], ["title", "review_time", "_sk"])
    bad_records = spark.createDataFrame([], "_sk long")

    ready = layer.get_ready_silver_df(source, bad_records)

    assert ready.select("review_date").first()[0].isoformat() == "1970-01-01"


def test_get_reason_returns_empty_schema_when_no_control_columns(spark):
    source = spark.createDataFrame([(1, "book")], ["_sk", "title"])

    result = get_reason(source)

    assert result.columns == ["_sk", "title", "reason"]
    assert result.count() == 0


def test_key_null_and_duplicate_records_are_marked(spark):
    layer = SilverLayer(spark, "books", {"title": "string", "price": "double"}, ["title"])
    source = spark.createDataFrame(
        [(None, "1", 1), ("A", "1", 2), ("A", "1", 3), ("A", "2", 4)],
        ["title", "price", "_sk"],
    )
    nulls = layer.get_key_null_df(source)
    duplicates = layer.get_duplicate_df(source, nulls)

    assert nulls.select("reason").first()[0] == ["_is_title_null"]
    assert {row.reason[0] for row in duplicates.select("reason").collect()} == {"_row_dup", "_key_dup"}


def test_no_review_time_returns_only_base_silver_columns(spark):
    layer = SilverLayer(spark, "books", {"title": "string"}, [])
    source = spark.createDataFrame([("A", 1)], ["title", "_sk"])
    ready = layer.get_ready_silver_df(source, spark.createDataFrame([], "_sk long"))

    assert "review_date" not in ready.columns


def test_cross_check_returns_each_unmatched_side(spark):
    books = spark.createDataFrame([(1, "Matched"), (2, "No review")], ["book_id", "title"])
    ratings = spark.createDataFrame([(1, "Matched"), (3, "No metadata")], ["book_id", "title"])

    books_only, ratings_only = cross_check_book_relationship(books, ratings)

    assert books_only.select("title", "issue_type").collect()[0].title == "No review"
    assert ratings_only.select("title", "issue_type").collect()[0].title == "No metadata"


def test_build_snake_case_source_columns_uses_sanitized_aliases(spark):
    source = spark.createDataFrame([(1, "A")], ["Book Title", "URLValue"])
    layer = BronzeLayer(spark, "unused", "books")

    aliases = layer.build_snake_case_source_columns(source)

    assert source.select(*aliases).columns == ["book_title", "url_value"]


def test_bronze_read_builds_metadata_projection_without_file_io(spark, monkeypatch):
    source = MagicMock()
    source.columns = ["Book Title"]
    projected = MagicMock()
    source.select.return_value = projected
    layer = BronzeLayer(spark, "unused", "books")
    monkeypatch.setattr(layer, "read_from_raw", lambda: source)

    assert layer.read() is projected
    assert source.select.called


def test_read_from_raw_uses_configured_path_without_file_io():
    fake_spark = MagicMock()
    layer = BronzeLayer(fake_spark, "raw/books.parquet", "books")

    layer.read_from_raw()

    fake_spark.read.parquet.assert_called_once_with("raw/books.parquet")


def test_read_from_bronze_assigns_surrogate_key_without_catalog_io(spark):
    bronze = MagicMock()
    projected = MagicMock()
    bronze.select.return_value = projected
    fake_spark = MagicMock()
    fake_spark.table.return_value = bronze

    assert SilverLayer(fake_spark, "books", {"title": "string"}, []).read_from_bronze_sk() is projected
    fake_spark.table.assert_called_once_with("books_bronze")


def test_duplicate_check_without_keys_is_empty(spark):
    layer = SilverLayer(spark, "books", {"title": "string"}, [])
    source = spark.createDataFrame([("A", 1)], ["title", "_sk"])

    assert layer.get_duplicate_df(source, spark.createDataFrame([], "_sk long")).count() == 0


def test_union_bad_records_combines_reason_arrays(spark):
    layer = SilverLayer(spark, "books", {"title": "string"}, ["title"])
    schema = "_sk long, title string, reason array<string>"
    invalid = spark.createDataFrame([(1, "A", ["_is_title_invalid"])], schema)
    nulls = spark.createDataFrame([(1, "A", ["_is_title_null"])], schema)
    duplicates = spark.createDataFrame([], schema)

    result = layer.union_bad_records(invalid, nulls, duplicates)

    assert set(result.first().reason) == {"_is_title_invalid", "_is_title_null"}


class _Writer:
    def __init__(self):
        self.saved_table = None

    def format(self, _value):
        return self

    def mode(self, _value):
        return self

    def option(self, _key, _value):
        return self

    def saveAsTable(self, table):
        self.saved_table = table


class _Frame:
    def __init__(self):
        self.writer = _Writer()

    @property
    def write(self):
        return self.writer


def test_write_methods_target_expected_tables(spark, monkeypatch):
    bronze = BronzeLayer(spark, "unused", "books")
    bronze_frame = _Frame()
    monkeypatch.setattr(bronze, "read", lambda: bronze_frame)
    bronze.write_bronze()

    silver = SilverLayer(spark, "books", {"title": "string"}, [])
    bad_frame = _Frame()
    ready_frame = _Frame()
    silver.load_bad_rec_to_table(bad_frame)
    silver.write_silver(ready_frame)

    assert bronze_frame.writer.saved_table == "books_bronze"
    assert bad_frame.writer.saved_table == "books_bad_records"
    assert ready_frame.writer.saved_table == "books_silver"
