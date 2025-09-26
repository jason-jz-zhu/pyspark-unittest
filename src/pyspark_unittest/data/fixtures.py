"""Common test fixtures for PySpark unit tests."""

from typing import Optional, List, Any
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType


def sample_dataframe(
    spark: SparkSession,
    rows: int = 10,
    columns: Optional[List[str]] = None
) -> DataFrame:
    """
    Create a simple sample DataFrame for testing.

    Args:
        spark: SparkSession to use
        rows: Number of rows to generate
        columns: Column names (default: ["id", "name", "value"])

    Returns:
        Sample DataFrame
    """
    if columns is None:
        columns = ["id", "name", "value"]

    data = []
    for i in range(rows):
        row = {
            "id": i + 1,
            "name": f"name_{i}",
            "value": float(i * 10)
        }
        # Filter to requested columns
        row_data = tuple(row.get(col, None) for col in columns)
        data.append(row_data)

    # Create schema based on columns
    schema_fields = []
    for col in columns:
        if col == "id":
            schema_fields.append(StructField(col, IntegerType(), False))
        elif col == "name":
            schema_fields.append(StructField(col, StringType(), True))
        elif col == "value":
            schema_fields.append(StructField(col, DoubleType(), True))
        else:
            schema_fields.append(StructField(col, StringType(), True))

    schema = StructType(schema_fields)
    return spark.createDataFrame(data, schema=schema)


def empty_dataframe(
    spark: SparkSession,
    schema: Optional[StructType] = None
) -> DataFrame:
    """
    Create an empty DataFrame with optional schema.

    Args:
        spark: SparkSession to use
        schema: Optional schema for the empty DataFrame

    Returns:
        Empty DataFrame
    """
    if schema is None:
        # Default schema
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("value", StringType(), True)
        ])

    return spark.createDataFrame([], schema=schema)


def null_dataframe(
    spark: SparkSession,
    rows: int = 10,
    null_probability: float = 0.3
) -> DataFrame:
    """
    Create a DataFrame with null values for testing null handling.

    Args:
        spark: SparkSession to use
        rows: Number of rows
        null_probability: Probability of null values (0-1)

    Returns:
        DataFrame with null values
    """
    import random

    data = []
    for i in range(rows):
        row = (
            i + 1,
            f"name_{i}" if random.random() > null_probability else None,
            float(i * 10) if random.random() > null_probability else None,
            "active" if random.random() > null_probability else None
        )
        data.append(row)

    schema = StructType([
        StructField("id", IntegerType(), False),
        StructField("name", StringType(), True),
        StructField("value", DoubleType(), True),
        StructField("status", StringType(), True)
    ])

    return spark.createDataFrame(data, schema=schema)


def duplicate_dataframe(
    spark: SparkSession,
    unique_rows: int = 5,
    duplicates_per_row: int = 3
) -> DataFrame:
    """
    Create a DataFrame with duplicate rows for testing deduplication.

    Args:
        spark: SparkSession to use
        unique_rows: Number of unique rows
        duplicates_per_row: Number of times each row is duplicated

    Returns:
        DataFrame with duplicate rows
    """
    data = []
    for i in range(unique_rows):
        row = (i + 1, f"name_{i}", float(i * 10))
        for _ in range(duplicates_per_row):
            data.append(row)

    schema = StructType([
        StructField("id", IntegerType(), False),
        StructField("name", StringType(), True),
        StructField("value", DoubleType(), True)
    ])

    # Shuffle to mix duplicates
    import random
    random.shuffle(data)

    return spark.createDataFrame(data, schema=schema)


def skewed_dataframe(
    spark: SparkSession,
    total_rows: int = 1000,
    skew_key: str = "A",
    skew_percentage: float = 0.8
) -> DataFrame:
    """
    Create a DataFrame with skewed data distribution.

    Args:
        spark: SparkSession to use
        total_rows: Total number of rows
        skew_key: The key value that will be over-represented
        skew_percentage: Percentage of rows with the skew_key

    Returns:
        DataFrame with skewed distribution
    """
    import random

    skewed_rows = int(total_rows * skew_percentage)
    other_rows = total_rows - skewed_rows

    data = []

    # Add skewed rows
    for i in range(skewed_rows):
        data.append((skew_key, f"value_{i}", random.uniform(0, 100)))

    # Add other rows with different keys
    other_keys = ["B", "C", "D", "E", "F"]
    for i in range(other_rows):
        key = random.choice(other_keys)
        data.append((key, f"value_{i}", random.uniform(0, 100)))

    # Shuffle to mix the data
    random.shuffle(data)

    schema = StructType([
        StructField("key", StringType(), False),
        StructField("value", StringType(), True),
        StructField("metric", DoubleType(), True)
    ])

    return spark.createDataFrame(data, schema=schema)


def time_series_dataframe(
    spark: SparkSession,
    start_date: str = "2024-01-01",
    days: int = 30,
    metrics_per_day: int = 24
) -> DataFrame:
    """
    Create a time series DataFrame for testing time-based operations.

    Args:
        spark: SparkSession to use
        start_date: Starting date (YYYY-MM-DD format)
        days: Number of days to generate
        metrics_per_day: Number of metric points per day

    Returns:
        Time series DataFrame
    """
    from datetime import datetime, timedelta
    import random

    start = datetime.strptime(start_date, "%Y-%m-%d")
    data = []

    for day in range(days):
        current_date = start + timedelta(days=day)

        for hour in range(metrics_per_day):
            timestamp = current_date + timedelta(hours=hour)

            # Generate some realistic metrics
            base_value = 100 + day * 2  # Trend
            seasonal = 20 * (1 if hour >= 9 and hour <= 17 else 0.5)  # Business hours
            noise = random.uniform(-10, 10)

            data.append((
                timestamp,
                base_value + seasonal + noise,
                random.randint(10, 100),  # Count metric
                random.choice(["sensor_1", "sensor_2", "sensor_3"])  # Source
            ))

    from pyspark.sql.types import TimestampType
    schema = StructType([
        StructField("timestamp", TimestampType(), False),
        StructField("value", DoubleType(), True),
        StructField("count", IntegerType(), True),
        StructField("source", StringType(), True)
    ])

    return spark.createDataFrame(data, schema=schema)