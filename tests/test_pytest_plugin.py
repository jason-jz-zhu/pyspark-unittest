"""Tests for pytest plugin functionality."""

import pytest


@pytest.mark.unit
def test_spark_fixture_available(spark):
    """Test that spark fixture is available."""
    assert spark is not None
    assert spark.sparkContext.appName == "pyspark-unittest-test"


@pytest.mark.unit
def test_spark_fixture_functionality(spark):
    """Test basic spark fixture functionality."""
    df = spark.range(10)
    assert df.count() == 10


@pytest.mark.unit
def test_sample_df_fixture(sample_df):
    """Test sample_df fixture."""
    assert sample_df is not None
    assert sample_df.count() > 0
    assert "id" in sample_df.columns


@pytest.mark.integration
def test_spark_session_isolation(spark):
    """Test that spark sessions are properly isolated between tests."""
    # This test should run independently
    df = spark.createDataFrame([(1, "test")], ["id", "value"])
    df.cache()
    assert df.count() == 1


@pytest.mark.integration
def test_multiple_operations(spark):
    """Test multiple Spark operations in pytest."""
    # Create data
    df1 = spark.range(100)

    # Transform
    df2 = df1.filter("id % 2 = 0").selectExpr("id", "id * 3 as tripled")

    # Aggregate
    result = df2.agg({"tripled": "sum"}).collect()[0][0]

    # Should be sum of 0, 6, 12, 18, ..., 294 (tripled even numbers 0-98)
    expected = sum(i * 3 for i in range(0, 100, 2))
    assert result == expected


@pytest.mark.slow
def test_large_dataset_processing(spark):
    """Test processing larger datasets (marked as slow)."""
    df = spark.range(10000)
    filtered = df.filter("id > 5000")
    count = filtered.count()
    assert count == 4999