"""Tests for SparkTestCase base class."""

import unittest
from pyspark.sql import DataFrame
from pyspark.sql.types import StructType, StructField, IntegerType, StringType

from pyspark_unittest import SparkTestCase


class TestSparkTestCase(SparkTestCase):
    """Test the SparkTestCase functionality."""

    def test_spark_session_available(self):
        """Test that SparkSession is available in tests."""
        self.assertIsNotNone(self.spark)
        self.assertEqual(self.spark.sparkContext.appName, "pyspark-unittest-test")

    def test_create_dataframe(self):
        """Test creating a DataFrame."""
        data = [("Alice", 25), ("Bob", 30), ("Charlie", 35)]
        schema = StructType([
            StructField("name", StringType(), False),
            StructField("age", IntegerType(), False)
        ])
        df = self.spark.createDataFrame(data, schema)

        self.assertIsInstance(df, DataFrame)
        self.assertEqual(df.count(), 3)
        self.assertEqual(len(df.columns), 2)
        self.assertIn("name", df.columns)
        self.assertIn("age", df.columns)

    def test_spark_range(self):
        """Test using spark.range()."""
        df = self.spark.range(10)
        self.assertEqual(df.count(), 10)
        self.assertEqual(df.columns, ["id"])

    def test_multiple_operations(self):
        """Test multiple Spark operations in one test."""
        # Create initial DataFrame
        df1 = self.spark.range(100)

        # Filter and transform
        df2 = df1.filter("id > 50").selectExpr("id", "id * 2 as doubled")

        # Verify results
        self.assertEqual(df2.count(), 49)  # 51-99 inclusive
        self.assertEqual(len(df2.columns), 2)

        # Collect and verify data
        results = df2.collect()
        self.assertEqual(results[0]["id"], 51)
        self.assertEqual(results[0]["doubled"], 102)

    def test_cleanup_between_tests(self):
        """Test that Spark context is properly managed between tests."""
        # This test should run independently without issues
        df = self.spark.range(5)
        df.cache()  # Cache the DataFrame
        self.assertEqual(df.count(), 5)
        # The framework should handle cleanup automatically


class TestSparkTestCaseInheritance(SparkTestCase):
    """Test inheritance from SparkTestCase works correctly."""

    def setUp(self):
        """Test custom setUp works with SparkTestCase."""
        super().setUp()
        self.custom_data = [("test", 1), ("data", 2)]

    def test_custom_setup(self):
        """Test that custom setUp was called."""
        self.assertEqual(len(self.custom_data), 2)

        # Also verify Spark is still available
        df = self.spark.createDataFrame(self.custom_data, ["col1", "col2"])
        self.assertEqual(df.count(), 2)


if __name__ == "__main__":
    unittest.main()