# Contributing to PySpark UnitTest Framework

Thank you for your interest in contributing to the PySpark UnitTest Framework! This document provides guidelines and information for contributors.

## Table of Contents

- [Code of Conduct](#code-of-conduct)
- [Getting Started](#getting-started)
- [Development Setup](#development-setup)
- [Making Changes](#making-changes)
- [Testing](#testing)
- [Code Style](#code-style)
- [Submitting Changes](#submitting-changes)
- [Release Process](#release-process)

## Code of Conduct

This project and everyone participating in it is governed by our Code of Conduct. By participating, you are expected to uphold this code. Please report unacceptable behavior to the project maintainers.

## Getting Started

### Prerequisites

- Python 3.8 or higher
- Java 11 (required for PySpark)
- Git

### Development Setup

1. **Fork and clone the repository**:
   ```bash
   git clone https://github.com/yourusername/pyspark-unittest.git
   cd pyspark-unittest
   ```

2. **Create a virtual environment**:
   ```bash
   python -m venv venv
   source venv/bin/activate  # On Windows: venv\Scripts\activate
   ```

3. **Install in development mode**:
   ```bash
   make install-dev
   # or
   pip install -e .[dev]
   ```

4. **Verify installation**:
   ```bash
   make test-unit
   ```

## Making Changes

### Branch Naming

Use descriptive branch names:
- `feature/add-new-assertion` for new features
- `fix/handle-null-dataframes` for bug fixes
- `docs/update-readme` for documentation
- `refactor/simplify-mock-builder` for refactoring

### Commit Messages

Follow conventional commit format:
```
type(scope): description

body (optional)

footer (optional)
```

Types:
- `feat`: New feature
- `fix`: Bug fix
- `docs`: Documentation changes
- `style`: Code style changes (formatting, etc.)
- `refactor`: Code refactoring
- `test`: Adding or updating tests
- `chore`: Maintenance tasks

Examples:
```
feat(assertions): add assert_column_exists function

fix(mock-builder): handle empty string patterns correctly

docs(readme): update installation instructions
```

## Testing

We use a comprehensive testing strategy:

### Running Tests

```bash
# Run all tests
make test

# Run specific test categories
make test-unit          # Fast unit tests
make test-integration   # Integration tests
make test-performance   # Performance benchmarks

# Run with coverage
make test-coverage

# Run tests on multiple Python versions
make tox-all
```

### Test Categories

We use pytest markers to categorize tests:

- `@pytest.mark.unit`: Fast, isolated tests
- `@pytest.mark.integration`: Tests that verify component interactions
- `@pytest.mark.performance`: Performance benchmarks
- `@pytest.mark.slow`: Tests that take longer to run

### Writing Tests

1. **Unit Tests**: Test individual functions and classes in isolation
   ```python
   @pytest.mark.unit
   def test_assert_dataframe_equal():
       # Test implementation
   ```

2. **Integration Tests**: Test component interactions
   ```python
   @pytest.mark.integration
   def test_spark_test_case_with_real_data():
       # Test implementation
   ```

3. **Performance Tests**: Benchmark critical functions
   ```python
   @pytest.mark.performance
   def test_large_dataframe_processing_performance():
       # Test implementation
   ```

### Test Data

- Use `MockDataBuilder` for generating test data
- Keep test datasets small for unit tests
- Use fixtures for commonly needed test data
- Clean up resources in test teardown

## Code Style

### Python Code Style

We use several tools to maintain code quality:

```bash
# Check formatting
make format

# Fix formatting issues
make format-fix

# Run linting
make lint

# Type checking
make type-check
```

### Style Guidelines

1. **PEP 8 Compliance**: Follow PEP 8 with these modifications:
   - Line length: 100 characters (not 79)
   - Use double quotes for strings

2. **Type Hints**: Add type hints to all public functions
   ```python
   def assert_dataframe_equal(
       actual: DataFrame,
       expected: DataFrame,
       check_row_order: bool = True
   ) -> None:
   ```

3. **Docstrings**: Use Google-style docstrings
   ```python
   def create_mock_dataframe(rows: int) -> DataFrame:
       """Create a mock DataFrame for testing.

       Args:
           rows: Number of rows to generate

       Returns:
           A DataFrame with mock data

       Example:
           >>> df = create_mock_dataframe(10)
           >>> df.count()
           10
       """
   ```

4. **Import Organization**: Use isort configuration
   ```python
   # Standard library imports
   import os
   from typing import Optional

   # Third-party imports
   import pytest
   from pyspark.sql import DataFrame

   # Local imports
   from pyspark_unittest.core import SparkTestCase
   ```

## Documentation

### API Documentation

- All public functions must have comprehensive docstrings
- Include examples in docstrings when helpful
- Document all parameters and return values
- Note any exceptions that might be raised

### README Updates

When adding new features:
1. Update the feature list in README.md
2. Add usage examples
3. Update installation instructions if needed

## Submitting Changes

### Pull Request Process

1. **Create a feature branch** from main:
   ```bash
   git checkout -b feature/your-feature-name
   ```

2. **Make your changes** following the guidelines above

3. **Add tests** for new functionality

4. **Update documentation** as needed

5. **Run the test suite**:
   ```bash
   make test
   make lint
   make type-check
   ```

6. **Push your branch** and create a pull request

### Pull Request Template

When creating a PR, include:

- **Description**: What does this PR do?
- **Motivation**: Why is this change needed?
- **Testing**: How was this tested?
- **Checklist**:
  - [ ] Tests added/updated
  - [ ] Documentation updated
  - [ ] Changelog updated (for significant changes)
  - [ ] All checks passing

### Review Process

1. All PRs require at least one review
2. All CI checks must pass
3. Code coverage should not decrease significantly
4. Breaking changes require special consideration

## Performance Considerations

When contributing:

1. **Profile new code** if it might impact performance
2. **Use appropriate Spark operations** (avoid `collect()` on large datasets)
3. **Consider memory usage** in test data generation
4. **Add performance tests** for critical paths

## Release Process

Releases are handled by maintainers:

1. **Version Bumping**: Update version in `pyproject.toml`
2. **Changelog**: Update `CHANGELOG.md`
3. **Tag**: Create a git tag (`v1.0.0`)
4. **CI/CD**: Automated testing and PyPI publication

## Getting Help

- **Issues**: Create an issue for bugs or feature requests
- **Discussions**: Use GitHub Discussions for questions
- **Documentation**: Check the README and API docs first

## Recognition

Contributors are recognized in:
- `CHANGELOG.md` for significant contributions
- GitHub contributors list
- Release notes for major features

Thank you for contributing to the PySpark UnitTest Framework!