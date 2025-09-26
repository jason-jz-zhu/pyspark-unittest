"""Tests for DataFrame assertion functions."""

import pytest
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType

from pyspark_unittest import (
    SparkTestCase,
    assert_dataframe_equal,
    assert_schema_equal,
    assert_no_nulls,
    assert_unique,
    assert_row_count,
    assert_column_values,
)


class TestDataFrameAssertions(SparkTestCase):
    """Test DataFrame assertion functions."""

    def setUp(self):
        """Set up test data."""
        super().setUp()

        # Create test DataFrames
        self.schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), False),
            StructField("score", DoubleType(), True)
        ])

        self.data1 = [(1, "Alice", 85.5), (2, "Bob", 92.0), (3, "Charlie", 78.5)]
        self.data2 = [(1, "Alice", 85.5), (2, "Bob", 92.0), (3, "Charlie", 78.5)]
        self.data3 = [(1, "Alice", 85.5), (2, "Bob", 92.0), (4, "David", 88.0)]

        self.df1 = self.spark.createDataFrame(self.data1, self.schema)
        self.df2 = self.spark.createDataFrame(self.data2, self.schema)
        self.df3 = self.spark.createDataFrame(self.data3, self.schema)

    def test_assert_dataframe_equal_success(self):
        """Test assert_dataframe_equal with identical DataFrames."""
        assert_dataframe_equal(self.df1, self.df2)

    def test_assert_dataframe_equal_failure(self):
        """Test assert_dataframe_equal with different DataFrames."""
        with self.assertRaises(AssertionError):
            assert_dataframe_equal(self.df1, self.df3)

    def test_assert_schema_equal_success(self):
        """Test assert_schema_equal with identical schemas."""
        assert_schema_equal(self.df1.schema, self.df2.schema)

    def test_assert_schema_equal_failure(self):
        """Test assert_schema_equal with different schemas."""
        other_schema = StructType([
            StructField("id", StringType(), False),  # Different type
            StructField("name", StringType(), False),
            StructField("score", DoubleType(), True)
        ])
        other_df = self.spark.createDataFrame([("1", "Alice", 85.5)], other_schema)

        with self.assertRaises(AssertionError):
            assert_schema_equal(self.df1.schema, other_df.schema)

    def test_assert_no_nulls_success(self):
        """Test assert_no_nulls with no null values."""
        # Create DataFrame without nulls in specified columns
        assert_no_nulls(self.df1, columns=["id", "name"])

    def test_assert_no_nulls_failure(self):
        """Test assert_no_nulls with null values."""
        # Create DataFrame with nulls
        data_with_nulls = [(1, "Alice", None), (2, None, 92.0)]
        df_nulls = self.spark.createDataFrame(data_with_nulls, self.schema)

        with self.assertRaises(AssertionError):
            assert_no_nulls(df_nulls, columns=["name"])

    def test_assert_unique_success(self):
        """Test assert_unique with unique values."""
        assert_unique(self.df1, columns=["id"])

    def test_assert_unique_failure(self):
        """Test assert_unique with duplicate values."""
        # Create DataFrame with duplicates
        data_with_dups = [(1, "Alice", 85.5), (1, "Bob", 92.0)]
        df_dups = self.spark.createDataFrame(data_with_dups, self.schema)

        with self.assertRaises(AssertionError):
            assert_unique(df_dups, columns=["id"])

    def test_assert_row_count_exact(self):
        """Test assert_row_count with exact match."""
        assert_row_count(self.df1, expected=3)

    def test_assert_row_count_greater_than(self):
        """Test assert_row_count with greater than operator."""
        assert_row_count(self.df1, expected=2, operator=">=")

    def test_assert_row_count_failure(self):
        """Test assert_row_count with mismatched count."""
        with self.assertRaises(AssertionError):
            assert_row_count(self.df1, expected=5)

    def test_assert_column_values_success(self):
        """Test assert_column_values with valid constraint."""
        assert_column_values(self.df1, "score", lambda col: col.between(70.0, 100.0))

    def test_assert_column_values_failure(self):
        """Test assert_column_values with invalid constraint."""
        with self.assertRaises(AssertionError):
            assert_column_values(self.df1, "score", lambda col: col > 100.0)


@pytest.mark.unit
def test_pytest_integration(spark):
    """Test that assertions work with pytest fixtures."""
    df = spark.range(5)
    assert_row_count(df, expected=5)

    with pytest.raises(AssertionError):
        assert_row_count(df, expected=10)


if __name__ == "__main__":
    unittest.main()