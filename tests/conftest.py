"""Test configuration and fixtures for pyspark_unittest tests."""

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark_test_session():
    """Create a test SparkSession for the entire test session."""
    spark = SparkSession.builder \
        .appName("pyspark-unittest-tests") \
        .master("local[2]") \
        .config("spark.sql.shuffle.partitions", "2") \
        .config("spark.sql.adaptive.enabled", "false") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .getOrCreate()

    # Set log level to reduce noise
    spark.sparkContext.setLogLevel("WARN")

    yield spark
    spark.stop()


def pytest_configure(config):
    """Configure pytest with custom markers."""
    config.addinivalue_line(
        "markers", "unit: Unit tests that run quickly and in isolation"
    )
    config.addinivalue_line(
        "markers", "integration: Integration tests that test component interactions"
    )
    config.addinivalue_line(
        "markers", "performance: Performance tests that measure execution time"
    )
    config.addinivalue_line(
        "markers", "slow: Tests that take longer to run"
    )