"""DataFrame assertion utilities."""

from typing import Optional, List, Union
import sys

from pyspark.sql import DataFrame
from pyspark.sql.types import StructType


def assert_dataframe_equal(
    actual: DataFrame,
    expected: DataFrame,
    check_row_order: bool = False,
    rtol: float = 0.0,
    atol: float = 0.0,
    check_column_names: bool = True,
    check_nullable: bool = True
) -> None:
    """
    Assert that two DataFrames are equal.

    This function wraps Spark 3.5+ assertDataFrameEqual with additional features
    for better error messages and compatibility.

    Args:
        actual: The actual DataFrame
        expected: The expected DataFrame
        check_row_order: Whether to check the order of rows (default False)
        rtol: Relative tolerance for float comparisons
        atol: Absolute tolerance for float comparisons
        check_column_names: Whether to check column names match
        check_nullable: Whether to check nullable flags in schema

    Raises:
        AssertionError: If DataFrames are not equal
    """
    # Try to use Spark 3.5+ built-in function
    try:
        from pyspark.testing import assertDataFrameEqual
        assertDataFrameEqual(
            actual,
            expected,
            checkRowOrder=check_row_order,
            rtol=rtol,
            atol=atol
        )
        return
    except ImportError:
        # Fall back to custom implementation for older Spark versions
        pass

    # Custom implementation for older Spark versions
    _assert_dataframe_equal_fallback(
        actual=actual,
        expected=expected,
        check_row_order=check_row_order,
        rtol=rtol,
        atol=atol,
        check_column_names=check_column_names,
        check_nullable=check_nullable
    )


def _assert_dataframe_equal_fallback(
    actual: DataFrame,
    expected: DataFrame,
    check_row_order: bool = False,
    rtol: float = 0.0,
    atol: float = 0.0,
    check_column_names: bool = True,
    check_nullable: bool = True
) -> None:
    """Fallback implementation for older Spark versions."""
    # Check schema
    if check_column_names:
        actual_cols = actual.columns
        expected_cols = expected.columns
        if actual_cols != expected_cols:
            raise AssertionError(
                f"Column names do not match.\n"
                f"Actual: {actual_cols}\n"
                f"Expected: {expected_cols}"
            )

    if check_nullable:
        actual_schema = actual.schema
        expected_schema = expected.schema
        if actual_schema != expected_schema:
            raise AssertionError(
                f"Schemas do not match.\n"
                f"Actual: {actual_schema}\n"
                f"Expected: {expected_schema}"
            )

    # Collect data for comparison
    if check_row_order:
        actual_rows = actual.collect()
        expected_rows = expected.collect()
    else:
        # Sort by all columns for comparison
        actual_rows = actual.orderBy(*actual.columns).collect()
        expected_rows = expected.orderBy(*expected.columns).collect()

    # Check row count
    if len(actual_rows) != len(expected_rows):
        raise AssertionError(
            f"Row counts do not match.\n"
            f"Actual: {len(actual_rows)}\n"
            f"Expected: {len(expected_rows)}"
        )

    # Compare rows
    for i, (actual_row, expected_row) in enumerate(zip(actual_rows, expected_rows)):
        for j, (actual_val, expected_val) in enumerate(zip(actual_row, expected_row)):
            if not _values_equal(actual_val, expected_val, rtol, atol):
                col_name = actual.columns[j]
                raise AssertionError(
                    f"Values do not match at row {i}, column '{col_name}'.\n"
                    f"Actual: {actual_val}\n"
                    f"Expected: {expected_val}"
                )


def _values_equal(actual: any, expected: any, rtol: float, atol: float) -> bool:
    """Check if two values are equal within tolerance."""
    # Handle None/null
    if actual is None and expected is None:
        return True
    if actual is None or expected is None:
        return False

    # Handle numeric types with tolerance
    if isinstance(actual, (int, float)) and isinstance(expected, (int, float)):
        if rtol > 0 or atol > 0:
            # Use numpy-like comparison
            return abs(actual - expected) <= atol + rtol * abs(expected)
        else:
            return actual == expected

    # Default equality
    return actual == expected


def assert_approx_dataframe_equal(
    actual: DataFrame,
    expected: DataFrame,
    rtol: float = 1e-7,
    atol: float = 1e-7,
    check_row_order: bool = False
) -> None:
    """
    Assert that two DataFrames are approximately equal.

    This is useful for comparing DataFrames with floating-point values.

    Args:
        actual: The actual DataFrame
        expected: The expected DataFrame
        rtol: Relative tolerance for float comparisons (default 1e-7)
        atol: Absolute tolerance for float comparisons (default 1e-7)
        check_row_order: Whether to check the order of rows (default False)

    Raises:
        AssertionError: If DataFrames are not approximately equal
    """
    assert_dataframe_equal(
        actual=actual,
        expected=expected,
        check_row_order=check_row_order,
        rtol=rtol,
        atol=atol
    )


def show_dataframe_diff(
    actual: DataFrame,
    expected: DataFrame,
    n: int = 20
) -> str:
    """
    Generate a string showing the differences between two DataFrames.

    Args:
        actual: The actual DataFrame
        expected: The expected DataFrame
        n: Number of rows to show (default 20)

    Returns:
        String representation of the differences
    """
    output = []
    output.append("=" * 50)
    output.append("Actual DataFrame:")
    output.append("-" * 30)

    # Capture show() output
    actual_str = _capture_dataframe_show(actual, n)
    output.append(actual_str)

    output.append("\n" + "=" * 50)
    output.append("Expected DataFrame:")
    output.append("-" * 30)

    expected_str = _capture_dataframe_show(expected, n)
    output.append(expected_str)

    output.append("=" * 50)

    return "\n".join(output)


def _capture_dataframe_show(df: DataFrame, n: int) -> str:
    """Capture the output of DataFrame.show()."""
    import io
    from contextlib import redirect_stdout

    f = io.StringIO()
    with redirect_stdout(f):
        df.show(n, truncate=False)
    return f.getvalue()