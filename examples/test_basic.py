"""Basic usage examples for PySpark UnitTest framework."""

from pyspark_unittest import SparkTestCase, assert_dataframe_equal
from pyspark.sql import functions as F


class TestBasicUsage(SparkTestCase):
    """Examples of basic PySpark testing patterns."""

    def test_simple_filter(self):
        """Test a simple filter transformation."""
        # Create test data
        df = self.spark.range(10)

        # Apply transformation
        result = df.filter("id >= 5")

        # Assert results
        self.assertEqual(result.count(), 5)

        # Check exact values
        expected = self.spark.createDataFrame(
            [(5,), (6,), (7,), (8,), (9,)],
            ["id"]
        )
        assert_dataframe_equal(result, expected)

    def test_aggregation(self):
        """Test aggregation operations."""
        # Create test data
        data = [
            ("A", 10),
            ("A", 20),
            ("B", 30),
            ("B", 40),
            ("C", 50)
        ]
        df = self.spark.createDataFrame(data, ["key", "value"])

        # Perform aggregation
        result = df.groupBy("key").agg(
            F.sum("value").alias("total"),
            F.count("value").alias("count")
        )

        # Verify results
        expected = self.spark.createDataFrame([
            ("A", 30, 2),
            ("B", 70, 2),
            ("C", 50, 1)
        ], ["key", "total", "count"])

        assert_dataframe_equal(result, expected, check_row_order=False)

    def test_join_operation(self):
        """Test DataFrame join operations."""
        # Create left DataFrame
        users = self.spark.createDataFrame([
            (1, "Alice"),
            (2, "Bob"),
            (3, "Charlie")
        ], ["user_id", "name"])

        # Create right DataFrame
        orders = self.spark.createDataFrame([
            (1, 100.0),
            (1, 50.0),
            (2, 200.0),
            (4, 75.0)  # User 4 doesn't exist
        ], ["user_id", "amount"])

        # Perform inner join
        result = users.join(orders, on="user_id", how="inner")

        # Check result
        self.assertEqual(result.count(), 3)
        self.assertIn("name", result.columns)
        self.assertIn("amount", result.columns)

        # Verify no user_id=3 in results (Charlie has no orders)
        charlie_orders = result.filter("name = 'Charlie'").count()
        self.assertEqual(charlie_orders, 0)

    def test_window_function(self):
        """Test window functions."""
        from pyspark.sql.window import Window

        # Create test data
        data = [
            ("A", "2024-01-01", 100),
            ("A", "2024-01-02", 150),
            ("A", "2024-01-03", 200),
            ("B", "2024-01-01", 50),
            ("B", "2024-01-02", 75)
        ]
        df = self.spark.createDataFrame(data, ["category", "date", "value"])

        # Define window
        window = Window.partitionBy("category").orderBy("date")

        # Add running total
        result = df.withColumn(
            "running_total",
            F.sum("value").over(window)
        )

        # Verify running totals
        category_a = result.filter("category = 'A'").orderBy("date").collect()
        self.assertEqual(category_a[0]["running_total"], 100)
        self.assertEqual(category_a[1]["running_total"], 250)
        self.assertEqual(category_a[2]["running_total"], 450)

    def test_udf_transformation(self):
        """Test User Defined Functions (UDFs)."""
        # Define UDF
        @F.udf(returnType="string")
        def categorize_age(age):
            if age < 18:
                return "minor"
            elif age < 65:
                return "adult"
            else:
                return "senior"

        # Create test data
        df = self.spark.createDataFrame([
            (1, 10),
            (2, 25),
            (3, 70)
        ], ["id", "age"])

        # Apply UDF
        result = df.withColumn("category", categorize_age("age"))

        # Verify categories
        categories = result.select("category").distinct().collect()
        category_values = [row["category"] for row in categories]

        self.assertIn("minor", category_values)
        self.assertIn("adult", category_values)
        self.assertIn("senior", category_values)

    def test_null_handling(self):
        """Test handling of null values."""
        # Create data with nulls
        data = [
            (1, "A", 10.0),
            (2, None, 20.0),
            (3, "C", None),
            (4, None, None)
        ]
        df = self.spark.createDataFrame(data, ["id", "name", "value"])

        # Drop rows with any null
        no_nulls = df.dropna()
        self.assertEqual(no_nulls.count(), 1)

        # Drop rows where specific columns are null
        name_required = df.dropna(subset=["name"])
        self.assertEqual(name_required.count(), 2)

        # Fill null values
        filled = df.fillna({"name": "Unknown", "value": 0.0})
        null_count = filled.filter(
            F.col("name").isNull() | F.col("value").isNull()
        ).count()
        self.assertEqual(null_count, 0)

    def test_schema_evolution(self):
        """Test schema validation and evolution."""
        from pyspark.sql.types import StructType, StructField, StringType, IntegerType

        # Define schema
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("age", IntegerType(), True)
        ])

        # Create DataFrame with schema
        data = [(1, "Alice", 25), (2, "Bob", 30)]
        df = self.spark.createDataFrame(data, schema=schema)

        # Verify schema
        self.assertEqual(len(df.schema.fields), 3)
        self.assertEqual(df.schema.fields[0].name, "id")
        self.assertFalse(df.schema.fields[0].nullable)
        self.assertTrue(df.schema.fields[1].nullable)

    def test_complex_types(self):
        """Test complex data types (arrays, maps, structs)."""
        from pyspark.sql.types import ArrayType, MapType

        # Create data with complex types
        data = [
            (1, ["tag1", "tag2"], {"key1": "value1"}),
            (2, ["tag3"], {"key2": "value2", "key3": "value3"})
        ]
        df = self.spark.createDataFrame(data, ["id", "tags", "metadata"])

        # Array operations
        result = df.withColumn("num_tags", F.size("tags"))
        self.assertEqual(result.filter("id = 1").first()["num_tags"], 2)

        # Explode array
        exploded = df.select("id", F.explode("tags").alias("tag"))
        self.assertEqual(exploded.count(), 3)

        # Map operations
        with_map_value = df.withColumn(
            "has_key1",
            F.col("metadata").getItem("key1").isNotNull()
        )
        key1_count = with_map_value.filter("has_key1 = true").count()
        self.assertEqual(key1_count, 1)