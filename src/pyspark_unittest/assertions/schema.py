"""Schema assertion utilities."""

from typing import List, Optional
from pyspark.sql.types import StructType, StructField, DataType


def assert_schema_equal(
    actual: StructType,
    expected: StructType,
    check_nullable: bool = True,
    check_metadata: bool = False
) -> None:
    """
    Assert that two schemas are equal.

    Args:
        actual: The actual schema
        expected: The expected schema
        check_nullable: Whether to check nullable flags (default True)
        check_metadata: Whether to check metadata (default False)

    Raises:
        AssertionError: If schemas are not equal
    """
    # Try to use Spark 3.5+ built-in function
    try:
        from pyspark.testing import assertSchemaEqual
        assertSchemaEqual(actual, expected)
        return
    except ImportError:
        # Fall back to custom implementation
        pass

    # Check field count
    if len(actual.fields) != len(expected.fields):
        raise AssertionError(
            f"Schema field counts do not match.\n"
            f"Actual: {len(actual.fields)} fields\n"
            f"Expected: {len(expected.fields)} fields"
        )

    # Check each field
    for actual_field, expected_field in zip(actual.fields, expected.fields):
        _assert_field_equal(
            actual_field,
            expected_field,
            check_nullable,
            check_metadata
        )


def _assert_field_equal(
    actual: StructField,
    expected: StructField,
    check_nullable: bool,
    check_metadata: bool
) -> None:
    """Assert that two StructFields are equal."""
    # Check name
    if actual.name != expected.name:
        raise AssertionError(
            f"Field names do not match.\n"
            f"Actual: {actual.name}\n"
            f"Expected: {expected.name}"
        )

    # Check data type
    if actual.dataType != expected.dataType:
        raise AssertionError(
            f"Field '{actual.name}' data types do not match.\n"
            f"Actual: {actual.dataType}\n"
            f"Expected: {expected.dataType}"
        )

    # Check nullable
    if check_nullable and actual.nullable != expected.nullable:
        raise AssertionError(
            f"Field '{actual.name}' nullable flags do not match.\n"
            f"Actual: nullable={actual.nullable}\n"
            f"Expected: nullable={expected.nullable}"
        )

    # Check metadata
    if check_metadata and actual.metadata != expected.metadata:
        raise AssertionError(
            f"Field '{actual.name}' metadata does not match.\n"
            f"Actual: {actual.metadata}\n"
            f"Expected: {expected.metadata}"
        )


def assert_schema_compatible(
    actual: StructType,
    expected: StructType,
    allow_nullable_mismatch: bool = True,
    allow_additional_fields: bool = False
) -> None:
    """
    Assert that actual schema is compatible with expected schema.

    Compatible means:
    - All expected fields exist in actual schema
    - Data types match for common fields
    - Optionally allow nullable mismatches
    - Optionally allow additional fields in actual

    Args:
        actual: The actual schema
        expected: The expected schema
        allow_nullable_mismatch: Whether to allow nullable flag differences
        allow_additional_fields: Whether to allow extra fields in actual

    Raises:
        AssertionError: If schemas are not compatible
    """
    expected_field_names = {field.name for field in expected.fields}
    actual_field_names = {field.name for field in actual.fields}

    # Check for missing fields
    missing_fields = expected_field_names - actual_field_names
    if missing_fields:
        raise AssertionError(
            f"Required fields missing in actual schema: {missing_fields}"
        )

    # Check for additional fields
    if not allow_additional_fields:
        extra_fields = actual_field_names - expected_field_names
        if extra_fields:
            raise AssertionError(
                f"Unexpected fields in actual schema: {extra_fields}"
            )

    # Create field maps for comparison
    actual_field_map = {field.name: field for field in actual.fields}
    expected_field_map = {field.name: field for field in expected.fields}

    # Check compatibility of common fields
    for field_name in expected_field_names:
        actual_field = actual_field_map[field_name]
        expected_field = expected_field_map[field_name]

        # Check data type
        if actual_field.dataType != expected_field.dataType:
            raise AssertionError(
                f"Field '{field_name}' data types are incompatible.\n"
                f"Actual: {actual_field.dataType}\n"
                f"Expected: {expected_field.dataType}"
            )

        # Check nullable compatibility
        if not allow_nullable_mismatch:
            # If expected is not nullable, actual must also not be nullable
            if not expected_field.nullable and actual_field.nullable:
                raise AssertionError(
                    f"Field '{field_name}' nullable incompatibility.\n"
                    f"Expected non-nullable but actual is nullable"
                )


def get_schema_diff(actual: StructType, expected: StructType) -> str:
    """
    Get a human-readable diff between two schemas.

    Args:
        actual: The actual schema
        expected: The expected schema

    Returns:
        String describing the differences
    """
    output = []
    output.append("Schema Comparison:")
    output.append("=" * 50)

    actual_field_map = {field.name: field for field in actual.fields}
    expected_field_map = {field.name: field for field in expected.fields}

    all_fields = sorted(set(actual_field_map.keys()) | set(expected_field_map.keys()))

    for field_name in all_fields:
        actual_field = actual_field_map.get(field_name)
        expected_field = expected_field_map.get(field_name)

        if actual_field and expected_field:
            if actual_field == expected_field:
                output.append(f"✓ {field_name}: {actual_field.dataType}")
            else:
                output.append(f"✗ {field_name}:")
                output.append(f"  Actual:   {actual_field.dataType} (nullable={actual_field.nullable})")
                output.append(f"  Expected: {expected_field.dataType} (nullable={expected_field.nullable})")
        elif actual_field:
            output.append(f"+ {field_name}: {actual_field.dataType} (only in actual)")
        else:
            output.append(f"- {field_name}: {expected_field.dataType} (only in expected)")

    output.append("=" * 50)
    return "\n".join(output)