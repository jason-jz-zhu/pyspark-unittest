"""Examples of data quality testing with PySpark UnitTest."""

from pyspark_unittest import (
    SparkTestCase,
    assert_no_nulls,
    assert_unique,
    assert_row_count,
    assert_column_values,
    assert_column_type,
    assert_column_range,
    MockDataBuilder
)
from pyspark.sql import functions as F


class TestDataQuality(SparkTestCase):
    """Examples of data quality validation patterns."""

    def test_null_validation(self):
        """Test null value detection and handling."""
        # Create data with nulls
        data = [
            (1, "Alice", 25, "active"),
            (2, None, 30, "active"),
            (3, "Charlie", None, "inactive"),
            (4, "Diana", 28, None)
        ]
        df = self.spark.createDataFrame(data, ["id", "name", "age", "status"])

        # Test that id column has no nulls
        assert_no_nulls(df, columns=["id"])

        # This would fail - commented out to show usage
        # assert_no_nulls(df, columns=["name"])  # Would raise AssertionError

        # Test specific columns
        try:
            assert_no_nulls(df, columns=["name", "age"])
        except AssertionError as e:
            self.assertIn("null values", str(e))

    def test_uniqueness_constraints(self):
        """Test uniqueness validation."""
        # Create data with duplicates
        data = [
            (1, "user1@example.com", "Alice"),
            (2, "user2@example.com", "Bob"),
            (3, "user1@example.com", "Charlie"),  # Duplicate email
            (4, "user4@example.com", "Diana")
        ]
        df = self.spark.createDataFrame(data, ["id", "email", "name"])

        # Test id uniqueness (should pass)
        assert_unique(df, columns=["id"])

        # Test email uniqueness (should fail)
        try:
            assert_unique(df, columns=["email"])
        except AssertionError as e:
            self.assertIn("duplicate", str(e))

        # Test composite key uniqueness
        df_with_composite = self.spark.createDataFrame([
            ("A", 1, 100),
            ("A", 2, 200),
            ("B", 1, 300),
            ("B", 2, 400)
        ], ["category", "subcategory", "value"])

        assert_unique(df_with_composite, columns=["category", "subcategory"])

    def test_row_count_validation(self):
        """Test row count assertions."""
        df = self.spark.range(100)

        # Exact count
        assert_row_count(df, expected=100, operator="==")

        # Minimum count
        assert_row_count(df, expected=50, operator=">=")

        # Maximum count
        assert_row_count(df, expected=200, operator="<=")

        # Not equal
        assert_row_count(df, expected=99, operator="!=")

    def test_column_value_constraints(self):
        """Test column value validation."""
        # Create test data
        users = (MockDataBuilder(self.spark)
                 .add_column("user_id", "integer", sequence=True)
                 .add_column("age", "integer", min_val=15, max_val=85)
                 .add_column("email", "string", pattern="user{n}@example.com")
                 .add_column("score", "double", min_val=0, max_val=100)
                 .build(rows=50))

        # Test age constraints using callable
        assert_column_values(
            users,
            "age",
            lambda col: (col >= 0) & (col <= 120)
        )

        # Test email format using SQL expression
        assert_column_values(
            users,
            "email",
            "email LIKE '%@example.com'"
        )

        # Test score range
        assert_column_values(
            users,
            "score",
            lambda col: col.between(0, 100)
        )

    def test_column_range_validation(self):
        """Test numeric range validation."""
        # Create data with scores
        scores = self.spark.createDataFrame([
            (1, 85.5),
            (2, 92.0),
            (3, 78.3),
            (4, 88.7),
            (5, 95.2)
        ], ["student_id", "score"])

        # Test valid range
        assert_column_range(scores, "score", min_val=0, max_val=100)

        # Test only minimum
        assert_column_range(scores, "score", min_val=70)

        # Test only maximum
        assert_column_range(scores, "score", max_val=100)

        # This would fail
        try:
            assert_column_range(scores, "score", min_val=90, max_val=100)
        except AssertionError as e:
            self.assertIn("outside range", str(e))

    def test_data_type_validation(self):
        """Test data type assertions."""
        from pyspark.sql.types import IntegerType, StringType, DoubleType

        df = self.spark.createDataFrame([
            (1, "Alice", 25.5, True),
            (2, "Bob", 30.0, False)
        ], ["id", "name", "score", "active"])

        # Test with Python types
        assert_column_type(df, "id", int)
        assert_column_type(df, "name", str)
        assert_column_type(df, "score", float)
        assert_column_type(df, "active", bool)

        # Test with Spark types
        assert_column_type(df, "id", IntegerType)
        assert_column_type(df, "name", StringType)
        assert_column_type(df, "score", DoubleType)

    def test_data_completeness(self):
        """Test data completeness validation."""
        # Create data with varying completeness
        data = [
            (1, "A", 100, "2024-01-01"),
            (2, "B", 200, "2024-01-02"),
            (3, "C", None, "2024-01-03"),
            (4, None, 400, "2024-01-04"),
            (5, "E", 500, None)
        ]
        df = self.spark.createDataFrame(
            data,
            ["id", "category", "value", "date"]
        )

        # Calculate completeness
        total_rows = df.count()
        complete_rows = df.dropna().count()
        completeness = complete_rows / total_rows

        # Assert minimum completeness threshold
        self.assertGreaterEqual(completeness, 0.4)  # 40% complete

        # Check specific column completeness
        id_completeness = df.filter(F.col("id").isNotNull()).count() / total_rows
        self.assertEqual(id_completeness, 1.0)  # ID is 100% complete

    def test_referential_integrity(self):
        """Test referential integrity between DataFrames."""
        # Parent table (users)
        users = self.spark.createDataFrame([
            (1, "Alice"),
            (2, "Bob"),
            (3, "Charlie")
        ], ["user_id", "name"])

        # Child table (orders)
        orders = self.spark.createDataFrame([
            (101, 1, 100.0),
            (102, 2, 200.0),
            (103, 1, 150.0),
            (104, 3, 300.0),
            # (105, 4, 400.0)  # This would violate referential integrity
        ], ["order_id", "user_id", "amount"])

        # Check referential integrity
        user_ids = users.select("user_id").distinct()
        order_user_ids = orders.select("user_id").distinct()

        # All order user_ids should exist in users
        orphaned = order_user_ids.join(
            user_ids,
            order_user_ids.user_id == user_ids.user_id,
            "left_anti"
        )

        self.assertEqual(
            orphaned.count(), 0,
            "Found orders with non-existent user_ids"
        )

    def test_business_rules(self):
        """Test complex business rule validation."""
        # Create transaction data
        transactions = (MockDataBuilder(self.spark)
                       .add_column("transaction_id", "integer", sequence=True)
                       .add_column("user_id", "integer", min_val=1, max_val=10)
                       .add_column("amount", "double", min_val=0.01, max_val=10000)
                       .add_column("transaction_type", "string",
                                 values=["purchase", "refund", "transfer"])
                       .build(rows=100))

        # Business rule: Refunds should not exceed $1000
        refunds = transactions.filter("transaction_type = 'refund'")

        if refunds.count() > 0:
            assert_column_values(
                refunds,
                "amount",
                lambda col: col <= 1000,
                message="Refund amounts should not exceed $1000"
            )

        # Business rule: All transactions must have positive amounts
        assert_column_values(
            transactions,
            "amount",
            lambda col: col > 0,
            message="All transactions must have positive amounts"
        )

    def test_data_distribution(self):
        """Test data distribution validation."""
        # Create data with known distribution
        df = (MockDataBuilder(self.spark)
              .add_column("id", "integer", sequence=True)
              .add_column("category", "string",
                        values=["A", "B", "C", "D"])
              .add_column("value", "double",
                        distribution="normal", mean=100, std=15)
              .build(rows=1000))

        # Check category distribution
        category_dist = df.groupBy("category").count()

        # Each category should have roughly 25% of data (±5%)
        total = df.count()
        for row in category_dist.collect():
            percentage = row["count"] / total
            self.assertGreater(percentage, 0.20)  # At least 20%
            self.assertLess(percentage, 0.30)     # At most 30%

        # Check value distribution statistics
        stats = df.select(
            F.mean("value").alias("mean"),
            F.stddev("value").alias("std"),
            F.min("value").alias("min"),
            F.max("value").alias("max")
        ).first()

        # Mean should be close to 100 (±5)
        self.assertAlmostEqual(stats["mean"], 100, delta=5)

        # Standard deviation should be close to 15 (±3)
        self.assertAlmostEqual(stats["std"], 15, delta=3)