"""Examples using pytest fixtures and features."""

import pytest
from pyspark_unittest import (
    assert_dataframe_equal,
    assert_no_nulls,
    assert_unique,
    assert_row_count,
    MockDataBuilder
)
from pyspark.sql import functions as F


def test_with_spark_fixture(spark):
    """Basic test using the spark fixture."""
    df = spark.range(100)
    result = df.filter("id % 2 == 0")
    assert result.count() == 50


def test_with_sample_fixture(sample_df):
    """Test using the pre-built sample DataFrame fixture."""
    assert sample_df.count() == 10
    assert "id" in sample_df.columns
    assert "name" in sample_df.columns
    assert "value" in sample_df.columns


def test_with_mock_builder_fixture(mock_builder):
    """Test using the MockDataBuilder fixture."""
    df = (mock_builder
          .add_column("user_id", "integer", sequence=True)
          .add_column("email", "string", pattern="user{n}@example.com")
          .add_column("age", "integer", min_val=18, max_val=65)
          .build(rows=50))

    assert df.count() == 50
    assert_no_nulls(df, columns=["user_id"])
    assert_unique(df, columns=["user_id"])


class TestUserTransformations:
    """Test class using class-scoped Spark session."""

    def test_user_filtering(self, spark_class):
        """Test user filtering logic."""
        users = spark_class.createDataFrame([
            (1, "Alice", 25, True),
            (2, "Bob", 17, True),
            (3, "Charlie", 30, False),
            (4, "Diana", 22, True)
        ], ["id", "name", "age", "active"])

        # Filter adult active users
        adults = users.filter((F.col("age") >= 18) & (F.col("active") == True))

        assert adults.count() == 3
        assert_row_count(adults, expected=3)

        # Verify all filtered users are adults
        min_age = adults.agg(F.min("age")).collect()[0][0]
        assert min_age >= 18

    def test_user_aggregation(self, spark_class):
        """Test user statistics aggregation."""
        users = spark_class.createDataFrame([
            ("USA", 25),
            ("USA", 30),
            ("UK", 22),
            ("UK", 28),
            ("UK", 35)
        ], ["country", "age"])

        # Calculate statistics by country
        stats = users.groupBy("country").agg(
            F.avg("age").alias("avg_age"),
            F.count("*").alias("user_count")
        )

        # Verify results
        usa_stats = stats.filter("country = 'USA'").first()
        assert usa_stats["avg_age"] == 27.5
        assert usa_stats["user_count"] == 2


@pytest.mark.parametrize("filter_value,expected_count", [
    (5, 5),
    (10, 0),
    (0, 10),
])
def test_parametrized_filtering(spark, filter_value, expected_count):
    """Test filtering with different parameters."""
    df = spark.range(10)
    result = df.filter(f"id < {filter_value}")
    assert result.count() == expected_count


def test_complex_transformation_pipeline(spark):
    """Test a complex transformation pipeline."""
    # Generate test data
    orders = (MockDataBuilder(spark)
              .add_column("order_id", "integer", sequence=True)
              .add_column("user_id", "integer", min_val=1, max_val=10)
              .add_column("product_id", "integer", min_val=1, max_val=50)
              .add_column("quantity", "integer", min_val=1, max_val=5)
              .add_column("price", "double", min_val=10.0, max_val=100.0)
              .build(rows=100))

    # Pipeline: Calculate order totals and user statistics
    result = (orders
              # Calculate order total
              .withColumn("total", F.col("quantity") * F.col("price"))
              # Group by user
              .groupBy("user_id")
              .agg(
                  F.count("order_id").alias("order_count"),
                  F.sum("total").alias("total_spent"),
                  F.avg("total").alias("avg_order_value")
              )
              # Add user category based on spending
              .withColumn(
                  "category",
                  F.when(F.col("total_spent") > 1000, "premium")
                  .when(F.col("total_spent") > 500, "regular")
                  .otherwise("basic")
              ))

    # Verify pipeline results
    assert result.count() <= 10  # At most 10 unique users
    assert_no_nulls(result)
    assert_unique(result, "user_id")

    # Check categories are assigned
    categories = result.select("category").distinct().collect()
    assert len(categories) > 0


@pytest.mark.slow
def test_large_dataset_processing(spark):
    """Test processing of large datasets (marked as slow)."""
    # Generate large dataset
    df = spark.range(1000000)

    # Complex transformation
    result = (df
              .filter("id % 2 == 0")
              .withColumn("squared", F.col("id") * F.col("id"))
              .filter("squared < 1000000")
              .groupBy((F.col("id") / 1000).cast("integer").alias("bucket"))
              .count())

    # Should have multiple buckets
    assert result.count() > 1
    assert_no_nulls(result)


@pytest.fixture
def transaction_data(spark):
    """Fixture providing transaction test data."""
    return spark.createDataFrame([
        ("2024-01-01", "user1", 100.0, "completed"),
        ("2024-01-02", "user1", 50.0, "completed"),
        ("2024-01-02", "user2", 200.0, "completed"),
        ("2024-01-03", "user1", 75.0, "pending"),
        ("2024-01-03", "user2", 150.0, "failed"),
    ], ["date", "user_id", "amount", "status"])


def test_with_custom_fixture(transaction_data):
    """Test using a custom fixture."""
    # Calculate completed transactions per user
    completed = (transaction_data
                 .filter("status = 'completed'")
                 .groupBy("user_id")
                 .agg(F.sum("amount").alias("total")))

    # Verify results
    user1_total = completed.filter("user_id = 'user1'").first()["total"]
    assert user1_total == 150.0

    user2_total = completed.filter("user_id = 'user2'").first()["total"]
    assert user2_total == 200.0