"""
PySpark UnitTest - A comprehensive enterprise-ready PySpark testing framework plugin.

This package provides a simple, powerful, and extensible testing framework for PySpark
applications that can be easily integrated into existing projects.
"""

__version__ = "0.1.0"

from pyspark_unittest.core.base import SparkTestCase
from pyspark_unittest.assertions.dataframe import (
    assert_dataframe_equal,
    assert_approx_dataframe_equal,
)
from pyspark_unittest.assertions.schema import (
    assert_schema_equal,
    assert_schema_compatible,
)
from pyspark_unittest.assertions.quality import (
    assert_no_nulls,
    assert_unique,
    assert_row_count,
    assert_column_values,
)
from pyspark_unittest.data.builders import MockDataBuilder
from pyspark_unittest.data.fixtures import (
    sample_dataframe,
    empty_dataframe,
)

__all__ = [
    # Core
    "SparkTestCase",
    # DataFrame Assertions
    "assert_dataframe_equal",
    "assert_approx_dataframe_equal",
    # Schema Assertions
    "assert_schema_equal",
    "assert_schema_compatible",
    # Data Quality Assertions
    "assert_no_nulls",
    "assert_unique",
    "assert_row_count",
    "assert_column_values",
    # Data Generation
    "MockDataBuilder",
    # Fixtures
    "sample_dataframe",
    "empty_dataframe",
]