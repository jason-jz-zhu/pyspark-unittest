"""Pytest plugin for PySpark unit testing."""

import pytest
from typing import Generator, Optional
from pyspark.sql import SparkSession

from pyspark_unittest.core.session import SparkSessionManager
from pyspark_unittest.core.config import Config


def pytest_addoption(parser):
    """Add PySpark-specific command line options."""
    group = parser.getgroup("pyspark")

    group.addoption(
        "--spark-master",
        action="store",
        default=None,
        help="Spark master URL (default: local[*])"
    )

    group.addoption(
        "--spark-app-name",
        action="store",
        default="pytest-pyspark",
        help="Spark application name"
    )

    group.addoption(
        "--spark-log-level",
        action="store",
        default="WARN",
        choices=["ALL", "DEBUG", "ERROR", "FATAL", "INFO", "OFF", "TRACE", "WARN"],
        help="Spark log level"
    )

    group.addoption(
        "--spark-ui-port",
        action="store",
        type=int,
        default=None,
        help="Spark UI port"
    )


def pytest_configure(config):
    """Configure pytest with PySpark markers."""
    config.addinivalue_line(
        "markers", "spark: mark test as requiring Spark"
    )
    config.addinivalue_line(
        "markers", "slow: mark test as slow running"
    )
    config.addinivalue_line(
        "markers", "integration: mark test as integration test"
    )
    config.addinivalue_line(
        "markers", "performance: mark test as performance test"
    )


@pytest.fixture(scope="session")
def spark_session(request) -> Generator[SparkSession, None, None]:
    """
    Session-scoped SparkSession fixture.

    Provides a SparkSession that is shared across all tests in a session.
    The session is automatically closed after all tests complete.

    Example:
        def test_something(spark_session):
            df = spark_session.range(10)
            assert df.count() == 10
    """
    # Get configuration from command line options
    config = Config.load()

    # Override with command line options if provided
    if request.config.getoption("--spark-master"):
        config.spark.master = request.config.getoption("--spark-master")

    config.spark.app_name = request.config.getoption("--spark-app-name")
    config.testing.log_level = request.config.getoption("--spark-log-level")

    if request.config.getoption("--spark-ui-port"):
        config.spark.configs["spark.ui.port"] = str(
            request.config.getoption("--spark-ui-port")
        )

    # Get or create SparkSession
    spark = SparkSessionManager.get_or_create("pytest-session", config)

    yield spark

    # Cleanup
    SparkSessionManager.stop("pytest-session")


@pytest.fixture(scope="class")
def spark_class(request) -> Generator[SparkSession, None, None]:
    """
    Class-scoped SparkSession fixture.

    Provides a SparkSession that is shared across all tests in a test class.
    The session is automatically closed after all tests in the class complete.

    Example:
        class TestMyClass:
            def test_one(self, spark_class):
                df = spark_class.range(10)
                assert df.count() == 10

            def test_two(self, spark_class):
                df = spark_class.range(20)
                assert df.count() == 20
    """
    config = Config.load()

    # Override with command line options if provided
    if request.config.getoption("--spark-master"):
        config.spark.master = request.config.getoption("--spark-master")

    class_name = request.cls.__name__ if request.cls else "default"
    spark = SparkSessionManager.get_or_create(f"pytest-class-{class_name}", config)

    yield spark

    SparkSessionManager.stop(f"pytest-class-{class_name}")


@pytest.fixture(scope="function")
def spark(request) -> Generator[SparkSession, None, None]:
    """
    Function-scoped SparkSession fixture.

    Provides a SparkSession that is created for each test function.
    The session is automatically closed after the test completes.

    This is the default fixture most tests should use.

    Example:
        def test_transformation(spark):
            df = spark.range(10)
            result = df.filter("id > 5")
            assert result.count() == 4
    """
    config = Config.load()

    # Override with command line options if provided
    if request.config.getoption("--spark-master"):
        config.spark.master = request.config.getoption("--spark-master")

    test_name = request.node.name
    spark = SparkSessionManager.get_or_create(f"pytest-function-{test_name}", config)

    # Clear cache before test
    spark.catalog.clearCache()

    yield spark

    # Cleanup after test
    spark.catalog.clearCache()
    SparkSessionManager.stop(f"pytest-function-{test_name}")


@pytest.fixture
def sample_df(spark):
    """
    Fixture that provides a simple sample DataFrame.

    Example:
        def test_with_sample(sample_df):
            assert sample_df.count() == 10
            assert "id" in sample_df.columns
    """
    from pyspark_unittest.data.fixtures import sample_dataframe
    return sample_dataframe(spark, rows=10)


@pytest.fixture
def empty_df(spark):
    """
    Fixture that provides an empty DataFrame.

    Example:
        def test_empty_handling(empty_df):
            assert empty_df.count() == 0
    """
    from pyspark_unittest.data.fixtures import empty_dataframe
    return empty_dataframe(spark)


@pytest.fixture
def mock_builder(spark):
    """
    Fixture that provides a MockDataBuilder instance.

    Example:
        def test_with_mock_data(mock_builder):
            df = (mock_builder
                  .add_column("id", "integer", sequence=True)
                  .add_column("name", "string")
                  .build(rows=100))
            assert df.count() == 100
    """
    from pyspark_unittest.data.builders import MockDataBuilder
    return MockDataBuilder(spark)


# Pytest hooks for better test reporting


def pytest_collection_modifyitems(config, items):
    """
    Modify test collection to add markers based on test names/locations.
    """
    for item in items:
        # Auto-mark tests in specific directories
        if "integration" in str(item.fspath):
            item.add_marker(pytest.mark.integration)
        elif "performance" in str(item.fspath):
            item.add_marker(pytest.mark.performance)

        # Auto-mark slow tests based on markers
        if item.get_closest_marker("slow"):
            item.add_marker(pytest.mark.skipif(
                not config.getoption("--runslow"),
                reason="need --runslow option to run"
            ))


def pytest_report_header(config):
    """Add PySpark information to pytest header."""
    try:
        from pyspark import __version__ as spark_version
        return [f"PySpark version: {spark_version}"]
    except ImportError:
        return ["PySpark: Not installed"]