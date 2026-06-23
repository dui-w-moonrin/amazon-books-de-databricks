def test_local_spark_fixture_starts(spark):
    assert spark.range(1).count() == 1
