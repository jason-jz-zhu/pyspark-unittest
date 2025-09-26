"""Tests for MockDataBuilder."""

import pytest
from pyspark.sql.types import IntegerType, StringType, DoubleType

from pyspark_unittest import SparkTestCase
from pyspark_unittest.data import MockDataBuilder


class TestMockDataBuilder(SparkTestCase):
    """Test MockDataBuilder functionality."""

    def test_basic_data_generation(self):
        """Test basic data generation with MockDataBuilder."""
        builder = MockDataBuilder(self.spark)
        df = (builder
              .add_column("id", "integer", sequence=True)
              .add_column("name", "string", pattern="user_{n}")
              .build(rows=10))

        self.assertEqual(df.count(), 10)
        self.assertEqual(len(df.columns), 2)
        self.assertIn("id", df.columns)
        self.assertIn("name", df.columns)

        # Verify data types
        schema_dict = {field.name: field.dataType for field in df.schema.fields}
        self.assertIsInstance(schema_dict["id"], IntegerType)
        self.assertIsInstance(schema_dict["name"], StringType)

        # Verify sequence generation
        ids = [row["id"] for row in df.select("id").collect()]
        self.assertEqual(ids, list(range(10)))

    def test_random_data_generation(self):
        """Test random data generation."""
        builder = MockDataBuilder(self.spark)
        df = (builder
              .add_column("age", "integer", min_val=18, max_val=65)
              .add_column("score", "double", distribution="normal", mean=75, std=10)
              .build(rows=100))

        self.assertEqual(df.count(), 100)

        # Collect data for validation
        ages = [row["age"] for row in df.select("age").collect()]
        scores = [row["score"] for row in df.select("score").collect()]

        # Verify age ranges
        self.assertTrue(all(18 <= age <= 65 for age in ages))

        # Verify score distribution (basic checks)
        mean_score = sum(scores) / len(scores)
        self.assertTrue(65 < mean_score < 85)  # Should be roughly around 75

    def test_string_patterns(self):
        """Test string pattern generation."""
        builder = MockDataBuilder(self.spark)
        df = (builder
              .add_column("id", "integer", sequence=True)
              .add_column("email", "string", pattern="user_{n}@test.com")
              .build(rows=5))

        emails = [row["email"] for row in df.select("email").collect()]
        expected = [f"user_{i}@test.com" for i in range(5)]
        self.assertEqual(emails, expected)

    def test_complex_schema(self):
        """Test building complex schema."""
        builder = MockDataBuilder(self.spark)
        df = (builder
              .add_column("id", "integer", sequence=True)
              .add_column("name", "string", pattern="person_{n}")
              .add_column("age", "integer", min_val=18, max_val=80)
              .add_column("salary", "double", min_val=30000, max_val=200000)
              .add_column("department", "string", values=["Engineering", "Sales", "Marketing"])
              .build(rows=50))

        self.assertEqual(df.count(), 50)
        self.assertEqual(len(df.columns), 5)

        # Verify department values
        departments = [row["department"] for row in df.select("department").collect()]
        valid_departments = {"Engineering", "Sales", "Marketing"}
        self.assertTrue(all(dept in valid_departments for dept in departments))

    def test_empty_dataframe(self):
        """Test building empty DataFrame."""
        builder = MockDataBuilder(self.spark)
        df = (builder
              .add_column("id", "integer")
              .build(rows=0))

        self.assertEqual(df.count(), 0)
        self.assertEqual(len(df.columns), 1)

    def test_fluent_interface(self):
        """Test that builder methods return self for chaining."""
        builder = MockDataBuilder(self.spark)
        result = builder.add_column("test", "string")
        self.assertIs(result, builder)


@pytest.mark.unit
def test_pytest_mock_data_builder(spark):
    """Test MockDataBuilder with pytest fixtures."""
    df = (MockDataBuilder(spark)
          .add_column("id", "integer", sequence=True)
          .add_column("value", "double", min_val=0, max_val=100)
          .build(rows=20))

    assert df.count() == 20
    assert len(df.columns) == 2


if __name__ == "__main__":
    import unittest
    unittest.main()