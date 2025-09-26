"""Data quality assertion utilities."""

from typing import List, Optional, Any, Union, Callable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def assert_no_nulls(
    df: DataFrame,
    columns: Optional[List[str]] = None,
    message: Optional[str] = None
) -> None:
    """
    Assert that specified columns have no null values.

    Args:
        df: DataFrame to check
        columns: List of column names to check (default: all columns)
        message: Optional custom error message

    Raises:
        AssertionError: If any nulls are found
    """
    if columns is None:
        columns = df.columns

    for column in columns:
        null_count = df.filter(F.col(column).isNull()).count()
        if null_count > 0:
            error_msg = message or f"Column '{column}' contains {null_count} null values"
            raise AssertionError(error_msg)


def assert_unique(
    df: DataFrame,
    columns: Union[str, List[str]],
    message: Optional[str] = None
) -> None:
    """
    Assert that values in specified columns are unique.

    Args:
        df: DataFrame to check
        columns: Column name(s) to check for uniqueness
        message: Optional custom error message

    Raises:
        AssertionError: If duplicate values are found
    """
    if isinstance(columns, str):
        columns = [columns]

    total_count = df.count()
    distinct_count = df.select(*columns).distinct().count()

    if total_count != distinct_count:
        duplicate_count = total_count - distinct_count
        error_msg = message or (
            f"Columns {columns} contain {duplicate_count} duplicate rows "
            f"(total: {total_count}, distinct: {distinct_count})"
        )
        raise AssertionError(error_msg)


def assert_row_count(
    df: DataFrame,
    expected: int,
    operator: str = "==",
    message: Optional[str] = None
) -> None:
    """
    Assert that DataFrame has expected row count.

    Args:
        df: DataFrame to check
        expected: Expected row count
        operator: Comparison operator ("==", ">=", "<=", ">", "<", "!=")
        message: Optional custom error message

    Raises:
        AssertionError: If row count doesn't match expectation
    """
    actual = df.count()

    operators = {
        "==": lambda a, e: a == e,
        "!=": lambda a, e: a != e,
        ">=": lambda a, e: a >= e,
        "<=": lambda a, e: a <= e,
        ">": lambda a, e: a > e,
        "<": lambda a, e: a < e,
    }

    if operator not in operators:
        raise ValueError(f"Invalid operator: {operator}. Must be one of {list(operators.keys())}")

    if not operators[operator](actual, expected):
        error_msg = message or f"Row count {actual} not {operator} {expected}"
        raise AssertionError(error_msg)


def assert_column_values(
    df: DataFrame,
    column: str,
    condition: Union[Callable, str],
    message: Optional[str] = None
) -> None:
    """
    Assert that all values in a column meet a condition.

    Args:
        df: DataFrame to check
        column: Column name to check
        condition: Either a callable that takes a Column and returns a Column expression,
                  or a SQL string condition
        message: Optional custom error message

    Examples:
        # Using callable
        assert_column_values(df, "age", lambda col: col >= 0)

        # Using SQL string
        assert_column_values(df, "age", "age >= 0 AND age <= 120")

    Raises:
        AssertionError: If any values don't meet the condition
    """
    if callable(condition):
        # Apply the callable to create a filter condition
        filter_expr = condition(F.col(column))
        invalid_df = df.filter(~filter_expr)
    else:
        # Use SQL string directly
        invalid_df = df.filter(f"NOT ({condition})")

    invalid_count = invalid_df.count()
    if invalid_count > 0:
        # Show some example invalid rows
        sample_rows = invalid_df.select(column).limit(5).collect()
        sample_values = [row[column] for row in sample_rows]

        error_msg = message or (
            f"Column '{column}' contains {invalid_count} values that don't meet condition. "
            f"Sample invalid values: {sample_values}"
        )
        raise AssertionError(error_msg)


def assert_column_type(
    df: DataFrame,
    column: str,
    expected_type: type,
    message: Optional[str] = None
) -> None:
    """
    Assert that a column has the expected data type.

    Args:
        df: DataFrame to check
        column: Column name to check
        expected_type: Expected Python type or Spark data type
        message: Optional custom error message

    Raises:
        AssertionError: If column type doesn't match
    """
    from pyspark.sql.types import (
        IntegerType, LongType, FloatType, DoubleType,
        StringType, BooleanType, DateType, TimestampType
    )

    # Map Python types to Spark types
    type_mapping = {
        int: (IntegerType, LongType),
        float: (FloatType, DoubleType),
        str: (StringType,),
        bool: (BooleanType,),
    }

    schema = df.schema
    field = None
    for f in schema.fields:
        if f.name == column:
            field = f
            break

    if field is None:
        raise AssertionError(f"Column '{column}' not found in DataFrame")

    actual_type = field.dataType

    # Check if expected_type is a Python type
    if expected_type in type_mapping:
        valid_spark_types = type_mapping[expected_type]
        if not any(isinstance(actual_type, t) for t in valid_spark_types):
            error_msg = message or (
                f"Column '{column}' has type {actual_type}, "
                f"expected one of {valid_spark_types}"
            )
            raise AssertionError(error_msg)
    else:
        # Direct Spark type comparison
        if not isinstance(actual_type, expected_type):
            error_msg = message or (
                f"Column '{column}' has type {actual_type}, "
                f"expected {expected_type}"
            )
            raise AssertionError(error_msg)


def assert_column_range(
    df: DataFrame,
    column: str,
    min_val: Optional[Any] = None,
    max_val: Optional[Any] = None,
    message: Optional[str] = None
) -> None:
    """
    Assert that all values in a column are within a range.

    Args:
        df: DataFrame to check
        column: Column name to check
        min_val: Minimum allowed value (inclusive)
        max_val: Maximum allowed value (inclusive)
        message: Optional custom error message

    Raises:
        AssertionError: If any values are outside the range
    """
    conditions = []
    if min_val is not None:
        conditions.append(F.col(column) >= min_val)
    if max_val is not None:
        conditions.append(F.col(column) <= max_val)

    if not conditions:
        raise ValueError("At least one of min_val or max_val must be specified")

    # Combine conditions
    combined_condition = conditions[0]
    for cond in conditions[1:]:
        combined_condition = combined_condition & cond

    # Find values outside range
    invalid_df = df.filter(~combined_condition)
    invalid_count = invalid_df.count()

    if invalid_count > 0:
        # Get min and max of invalid values
        stats = invalid_df.agg(
            F.min(column).alias("min_invalid"),
            F.max(column).alias("max_invalid")
        ).collect()[0]

        range_str = f"[{min_val if min_val is not None else '-∞'}, " \
                   f"{max_val if max_val is not None else '+∞'}]"

        error_msg = message or (
            f"Column '{column}' contains {invalid_count} values outside range {range_str}. "
            f"Invalid value range: [{stats['min_invalid']}, {stats['max_invalid']}]"
        )
        raise AssertionError(error_msg)