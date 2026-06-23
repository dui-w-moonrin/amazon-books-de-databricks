import pytest

from unittest.mock import MagicMock

from pipeline.tasks import _table, apply_filters, build_serving_table, run_bronze, run_cross_check, run_gold, run_silver, write_delta_table


def test_apply_filters_rejects_unknown_condition(spark):
    with pytest.raises(ValueError, match="Unsupported filter condition"):
        apply_filters(spark.range(1), [{"column": "id", "condition": "contains"}])


def test_build_serving_table_selects_filters_and_deduplicates(spark, monkeypatch):
    source = spark.createDataFrame([(1, "A"), (1, "A"), (2, None)], ["id", "text"])
    monkeypatch.setattr("pipeline.tasks._table", lambda _spark, _name: source)

    result = build_serving_table(
        spark,
        {
            "source_table": "reviews",
            "select_columns": ["id", "text"],
            "filters": [{"column": "text", "condition": "is_not_null"}],
            "deduplicate_on": ["id"],
        },
    )

    assert result.collect() == [source.first()]


def test_run_gold_writes_each_serving_table(spark, monkeypatch):
    writes = []
    monkeypatch.setattr("pipeline.tasks.build_serving_table", lambda _spark, cfg: cfg["output_table"])
    monkeypatch.setattr("pipeline.tasks.write_delta_table", lambda df, table, mode: writes.append((df, table, mode)))

    run_gold(spark, {"write_mode": "overwrite", "serving_tables": [{"output_table": "da"}, {"output_table": "ds"}]})

    assert writes == [("da", "da", "overwrite"), ("ds", "ds", "overwrite")]


def test_run_bronze_passes_config_to_layer(spark, monkeypatch):
    layer = MagicMock()
    monkeypatch.setattr("pipeline.tasks.BronzeLayer", lambda *args: layer)

    run_bronze(spark, {"file_path": "raw.parquet", "base_table_name": "books", "write_mode": "append"})

    layer.write_bronze.assert_called_once_with("append")


def test_run_silver_applies_enabled_quality_checks(spark, monkeypatch):
    layer = MagicMock()
    bronze = MagicMock()
    layer.read_from_bronze_sk.return_value = bronze
    layer.get_invalid_df.return_value = MagicMock()
    layer.get_key_null_df.return_value = MagicMock()
    layer.get_duplicate_df.return_value = MagicMock()
    layer.union_bad_records.return_value = MagicMock()
    layer.get_ready_silver_df.return_value = MagicMock()
    monkeypatch.setattr("pipeline.tasks.SilverLayer", lambda *args: layer)

    run_silver(spark, {"base_table_name": "books", "schema_detail": {"title": "string"}, "keys": ["title"]})

    layer.get_key_null_df.assert_called_once_with(bronze)
    layer.get_duplicate_df.assert_called_once()
    layer.load_bad_rec_to_table.assert_called_once()
    layer.write_silver.assert_called_once()


def test_run_silver_skips_optional_quality_checks(spark, monkeypatch):
    layer = MagicMock()
    bronze = MagicMock()
    empty = MagicMock()
    bronze.limit.return_value.select.return_value = empty
    layer.read_from_bronze_sk.return_value = bronze
    layer.get_invalid_df.return_value = MagicMock()
    layer.union_bad_records.return_value = MagicMock()
    layer.get_ready_silver_df.return_value = MagicMock()
    monkeypatch.setattr("pipeline.tasks.SilverLayer", lambda *args: layer)

    run_silver(spark, {"base_table_name": "reviews", "schema_detail": {"title": "string"}, "keys": [], "enable_key_check": False, "enable_duplicate_check": False})

    layer.get_key_null_df.assert_not_called()
    layer.get_duplicate_df.assert_not_called()


def test_apply_filters_supports_is_null(spark):
    result = apply_filters(spark.createDataFrame([(1,), (None,)], ["id"]), [{"column": "id", "condition": "is_null"}])

    assert result.collect()[0].id is None


def test_build_serving_table_rejects_missing_columns(spark, monkeypatch):
    monkeypatch.setattr("pipeline.tasks._table", lambda *_: spark.range(1))

    with pytest.raises(ValueError, match="Missing columns in source"):
        build_serving_table(spark, {"source_table": "source", "select_columns": ["missing"]})


def test_build_serving_table_keeps_rows_when_deduplicate_is_empty(spark, monkeypatch):
    source = spark.createDataFrame([(1,), (1,)], ["id"])
    monkeypatch.setattr("pipeline.tasks._table", lambda *_: source)

    result = build_serving_table(spark, {"source_table": "source", "select_columns": ["id"]})

    assert result.count() == 2


class _Writer:
    def __init__(self):
        self.saved = None

    def format(self, _): return self
    def mode(self, _): return self
    def option(self, *_): return self
    def saveAsTable(self, table): self.saved = table


class _Output:
    def __init__(self): self.writer = _Writer()
    @property
    def write(self): return self.writer


def test_write_delta_table_and_table_helper_use_requested_targets():
    spark = MagicMock()
    output = _Output()

    assert _table(spark, "silver") is spark.table.return_value
    write_delta_table(output, "gold", "append")
    assert output.writer.saved == "gold"


def test_run_cross_check_publishes_both_qc_outputs(spark, monkeypatch):
    data = spark.createDataFrame([(1, "Book")], ["book_id", "title"])
    ratings = spark.createDataFrame([(2, "Review")], ["book_id", "title"])
    saved = []
    monkeypatch.setattr("pipeline.tasks._table", lambda _spark, name: data if name == "data" else ratings)
    original = __import__("pipeline.tasks", fromlist=["F"])
    monkeypatch.setattr(original, "write_delta_table", lambda *_: None)
    # Exercise the real writer chain with a small wrapper around DataFrame outputs.
    monkeypatch.setattr("pipeline.tasks.DataFrameWriter", MagicMock(), raising=False)

    conf = {"books_data_silver_table": "data", "books_rating_silver_table": "ratings", "qc_books_data_without_rating_table": "q1", "qc_books_rating_without_books_data_table": "q2"}
    # The production function owns the writer boundary; replace only its terminal method.
    monkeypatch.setattr(type(data.write), "saveAsTable", lambda self, table: saved.append(table), raising=False)
    run_cross_check(spark, conf)
    assert set(saved) == {"q1", "q2"}
