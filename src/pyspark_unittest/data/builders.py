"""Test data builders for creating mock DataFrames."""

import random
import string
from datetime import datetime, timedelta, date
from typing import List, Optional, Any, Union, Dict, Callable
from dataclasses import dataclass

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, LongType, FloatType, DoubleType,
    BooleanType, DateType, TimestampType, ArrayType, MapType
)


@dataclass
class ColumnSpec:
    """Specification for a column in mock data."""
    name: str
    data_type: Any
    nullable: bool = True
    generator: Optional[Callable] = None
    values: Optional[List[Any]] = None
    pattern: Optional[str] = None
    distribution: Optional[str] = None
    params: Dict[str, Any] = None


class MockDataBuilder:
    """
    Fluent API for building mock DataFrames.

    Example:
        df = (MockDataBuilder(spark)
              .add_column("id", "integer", sequence=True)
              .add_column("name", "string", pattern="user_{n}")
              .add_column("age", "integer", min_val=18, max_val=65)
              .add_column("score", "double", distribution="normal", mean=75, std=10)
              .build(rows=100))
    """

    def __init__(self, spark: SparkSession):
        """
        Initialize MockDataBuilder.

        Args:
            spark: SparkSession to use for creating DataFrames
        """
        self.spark = spark
        self.columns: List[ColumnSpec] = []
        self._seed: Optional[int] = None

    def seed(self, seed: int) -> "MockDataBuilder":
        """
        Set random seed for reproducible data generation.

        Args:
            seed: Random seed value

        Returns:
            Self for method chaining
        """
        self._seed = seed
        random.seed(seed)
        return self

    def add_column(
        self,
        name: str,
        data_type: Union[str, Any],
        nullable: bool = True,
        sequence: bool = False,
        values: Optional[List[Any]] = None,
        pattern: Optional[str] = None,
        distribution: Optional[str] = None,
        min_val: Optional[Any] = None,
        max_val: Optional[Any] = None,
        mean: Optional[float] = None,
        std: Optional[float] = None,
        unique: bool = False,
        null_probability: float = 0.0
    ) -> "MockDataBuilder":
        """
        Add a column specification.

        Args:
            name: Column name
            data_type: Data type (string name or Spark type)
            nullable: Whether column is nullable
            sequence: Generate sequential values
            values: List of values to choose from
            pattern: Pattern for string generation (use {n} for row number)
            distribution: Distribution type ("uniform", "normal", "exponential")
            min_val: Minimum value for numeric types
            max_val: Maximum value for numeric types
            mean: Mean for normal distribution
            std: Standard deviation for normal distribution
            unique: Ensure unique values
            null_probability: Probability of null values (0-1)

        Returns:
            Self for method chaining
        """
        spark_type = self._parse_data_type(data_type)

        # Create generator based on parameters
        generator = self._create_generator(
            data_type=spark_type,
            sequence=sequence,
            values=values,
            pattern=pattern,
            distribution=distribution,
            min_val=min_val,
            max_val=max_val,
            mean=mean,
            std=std,
            unique=unique,
            null_probability=null_probability
        )

        column_spec = ColumnSpec(
            name=name,
            data_type=spark_type,
            nullable=nullable,
            generator=generator
        )

        self.columns.append(column_spec)
        return self

    def add_id_column(self, name: str = "id", start: int = 1) -> "MockDataBuilder":
        """
        Add an auto-incrementing ID column.

        Args:
            name: Column name (default "id")
            start: Starting value (default 1)

        Returns:
            Self for method chaining
        """
        return self.add_column(name, "long", sequence=True, min_val=start, nullable=False)

    def add_timestamp_column(
        self,
        name: str = "timestamp",
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None
    ) -> "MockDataBuilder":
        """
        Add a timestamp column with random dates.

        Args:
            name: Column name
            start_date: Start of date range
            end_date: End of date range

        Returns:
            Self for method chaining
        """
        if start_date is None:
            start_date = datetime.now() - timedelta(days=365)
        if end_date is None:
            end_date = datetime.now()

        return self.add_column(
            name, "timestamp",
            min_val=start_date,
            max_val=end_date
        )

    def build(self, rows: int = 100) -> DataFrame:
        """
        Build the DataFrame with specified number of rows.

        Args:
            rows: Number of rows to generate

        Returns:
            Generated DataFrame
        """
        if not self.columns:
            raise ValueError("No columns defined. Use add_column() to add columns.")

        # Generate data for each column
        data = []
        for i in range(rows):
            row = []
            for column in self.columns:
                value = column.generator(i) if column.generator else None
                row.append(value)
            data.append(tuple(row))

        # Create schema
        fields = [
            StructField(col.name, col.data_type, col.nullable)
            for col in self.columns
        ]
        schema = StructType(fields)

        # Create DataFrame
        return self.spark.createDataFrame(data, schema=schema)

    def _parse_data_type(self, data_type: Union[str, Any]) -> Any:
        """Parse data type string or return Spark type directly."""
        if isinstance(data_type, str):
            type_mapping = {
                "string": StringType(),
                "int": IntegerType(),
                "integer": IntegerType(),
                "long": LongType(),
                "bigint": LongType(),
                "float": FloatType(),
                "double": DoubleType(),
                "boolean": BooleanType(),
                "bool": BooleanType(),
                "date": DateType(),
                "timestamp": TimestampType(),
            }
            return type_mapping.get(data_type.lower(), StringType())
        return data_type

    def _create_generator(
        self,
        data_type: Any,
        sequence: bool = False,
        values: Optional[List[Any]] = None,
        pattern: Optional[str] = None,
        distribution: Optional[str] = None,
        min_val: Optional[Any] = None,
        max_val: Optional[Any] = None,
        mean: Optional[float] = None,
        std: Optional[float] = None,
        unique: bool = False,
        null_probability: float = 0.0
    ) -> Callable:
        """Create a value generator function based on parameters."""
        seen_values = set() if unique else None

        def generator(row_num: int) -> Any:
            # Handle null probability
            if null_probability > 0 and random.random() < null_probability:
                return None

            # Handle predefined values
            if values is not None:
                return random.choice(values)

            # Handle sequence
            if sequence:
                if isinstance(data_type, (IntegerType, LongType)):
                    return (min_val or 0) + row_num
                elif isinstance(data_type, StringType):
                    return f"{pattern or 'row_'}{row_num}"

            # Handle pattern for strings
            if pattern and isinstance(data_type, StringType):
                return pattern.format(n=row_num, i=row_num)

            # Generate based on data type
            if isinstance(data_type, StringType):
                length = random.randint(5, 20)
                value = ''.join(random.choices(string.ascii_letters + string.digits, k=length))
                if unique and seen_values is not None:
                    while value in seen_values:
                        value = ''.join(random.choices(string.ascii_letters + string.digits, k=length))
                    seen_values.add(value)
                return value

            elif isinstance(data_type, (IntegerType, LongType)):
                min_v = min_val if min_val is not None else 0
                max_v = max_val if max_val is not None else 1000000

                if distribution == "normal":
                    m = mean if mean is not None else (min_v + max_v) / 2
                    s = std if std is not None else (max_v - min_v) / 6
                    value = int(random.gauss(m, s))
                    value = max(min_v, min(max_v, value))  # Clip to range
                else:
                    value = random.randint(min_v, max_v)

                if unique and seen_values is not None:
                    while value in seen_values:
                        value = random.randint(min_v, max_v)
                    seen_values.add(value)
                return value

            elif isinstance(data_type, (FloatType, DoubleType)):
                min_v = min_val if min_val is not None else 0.0
                max_v = max_val if max_val is not None else 1000.0

                if distribution == "normal":
                    m = mean if mean is not None else (min_v + max_v) / 2
                    s = std if std is not None else (max_v - min_v) / 6
                    value = random.gauss(m, s)
                    value = max(min_v, min(max_v, value))  # Clip to range
                elif distribution == "exponential":
                    lambd = 1 / (mean if mean is not None else 1.0)
                    value = random.expovariate(lambd)
                    value = max(min_v, min(max_v, value))
                else:
                    value = random.uniform(min_v, max_v)
                return value

            elif isinstance(data_type, BooleanType):
                return random.choice([True, False])

            elif isinstance(data_type, DateType):
                min_d = min_val if min_val is not None else date(2020, 1, 1)
                max_d = max_val if max_val is not None else date.today()

                # Convert to ordinal for random selection
                min_ordinal = min_d.toordinal()
                max_ordinal = max_d.toordinal()
                random_ordinal = random.randint(min_ordinal, max_ordinal)
                return date.fromordinal(random_ordinal)

            elif isinstance(data_type, TimestampType):
                min_t = min_val if min_val is not None else datetime(2020, 1, 1)
                max_t = max_val if max_val is not None else datetime.now()

                # Convert to timestamp for random selection
                min_ts = min_t.timestamp()
                max_ts = max_t.timestamp()
                random_ts = random.uniform(min_ts, max_ts)
                return datetime.fromtimestamp(random_ts)

            else:
                return None

        return generator


class DataFrameFactory:
    """
    Factory for creating common test DataFrames.
    """

    @staticmethod
    def create_users_df(spark: SparkSession, rows: int = 100) -> DataFrame:
        """Create a sample users DataFrame."""
        return (MockDataBuilder(spark)
                .add_id_column("user_id")
                .add_column("username", "string", pattern="user_{n}")
                .add_column("email", "string", pattern="user{n}@example.com")
                .add_column("age", "integer", min_val=18, max_val=80)
                .add_column("created_at", "timestamp")
                .add_column("is_active", "boolean")
                .build(rows=rows))

    @staticmethod
    def create_transactions_df(spark: SparkSession, rows: int = 1000) -> DataFrame:
        """Create a sample transactions DataFrame."""
        return (MockDataBuilder(spark)
                .add_id_column("transaction_id")
                .add_column("user_id", "integer", min_val=1, max_val=100)
                .add_column("amount", "double", min_val=0.01, max_val=10000.0)
                .add_column("currency", "string", values=["USD", "EUR", "GBP", "JPY"])
                .add_column("status", "string", values=["pending", "completed", "failed"])
                .add_timestamp_column("transaction_date")
                .build(rows=rows))

    @staticmethod
    def create_products_df(spark: SparkSession, rows: int = 500) -> DataFrame:
        """Create a sample products DataFrame."""
        categories = ["Electronics", "Clothing", "Food", "Books", "Sports", "Home"]
        return (MockDataBuilder(spark)
                .add_id_column("product_id")
                .add_column("name", "string", pattern="Product_{n}")
                .add_column("category", "string", values=categories)
                .add_column("price", "double", min_val=0.99, max_val=999.99)
                .add_column("stock_quantity", "integer", min_val=0, max_val=1000)
                .add_column("is_available", "boolean")
                .build(rows=rows))