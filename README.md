# PySpark UnitTest Framework

[![PyPI version](https://badge.fury.io/py/pyspark-unittest.svg)](https://badge.fury.io/py/pyspark-unittest)
[![Python versions](https://img.shields.io/pypi/pyversions/pyspark-unittest.svg)](https://pypi.org/project/pyspark-unittest)
[![License](https://img.shields.io/pypi/l/pyspark-unittest.svg)](https://github.com/jiazhenzhu/pyspark-unittest/blob/main/LICENSE)
[![CircleCI](https://circleci.com/gh/jiazhenzhu/pyspark-unittest.svg?style=shield)](https://circleci.com/gh/jiazhenzhu/pyspark-unittest)
[![codecov](https://codecov.io/gh/jiazhenzhu/pyspark-unittest/branch/main/graph/badge.svg)](https://codecov.io/gh/jiazhenzhu/pyspark-unittest)
[![Documentation Status](https://readthedocs.org/projects/pyspark-unittest/badge/?version=latest)](https://pyspark-unittest.readthedocs.io/en/latest/?badge=latest)

A comprehensive, enterprise-ready PySpark unit testing framework designed as a **plugin** for existing projects. Zero configuration required - just install and start testing!

## Table of Contents

- [Features](#features)
- [Installation](#installation)
- [Quick Start](#quick-start)
- [Core Features](#core-features)
- [Configuration](#configuration-optional)
- [Migration Guide](#migration-guide)
- [Advanced Usage](#advanced-usage)
- [Best Practices](#best-practices)
- [Examples](#examples)
- [Contributing](#contributing)
- [License](#license)

## Features

- 🚀 **Zero Configuration**: Works out of the box with sensible defaults
- 🔌 **True Plugin Architecture**: No project structure changes needed
- 🎯 **Rich Assertions**: Comprehensive DataFrame and schema validation
- 🏗️ **Test Data Generation**: Fluent API for creating mock data
- ⚡ **Performance Testing**: Built-in benchmarking and profiling
- 🧪 **Pytest Integration**: Full pytest support with fixtures
- 🏢 **Enterprise Ready**: Production-grade with proper resource management

## Installation

### From PyPI (Recommended)

```bash
# Install the latest stable version
pip install pyspark-unittest

# Or with specific optional dependencies
pip install pyspark-unittest[performance]  # Performance testing utilities
pip install pyspark-unittest[streaming]    # Streaming testing support
pip install pyspark-unittest[ml]          # Machine learning testing helpers
pip install pyspark-unittest[all]         # All optional dependencies
```

### Development Installation

```bash
# Clone the repository
git clone https://github.com/jiazhenzhu/pyspark-unittest.git
cd pyspark-unittest

# Install in development mode
pip install -e .[dev]
```

### Requirements

- **Python**: 3.8, 3.9, 3.10, or 3.11
- **Java**: 11 or higher (required for PySpark)
- **PySpark**: 3.5.0 or higher

### Verify Installation

```python
import pyspark_unittest
print(f"PySpark UnitTest version: {pyspark_unittest.__version__}")

# Quick test
from pyspark_unittest import SparkTestCase
print("Installation successful!")
```

## Quick Start

### 1. Using with unittest (Zero Config)

```python
from pyspark_unittest import SparkTestCase, assert_dataframe_equal

class TestMyTransformation(SparkTestCase):
    def test_simple_transformation(self):
        # SparkSession automatically available as self.spark
        df = self.spark.range(10)
        result = df.filter("id > 5")

        expected = self.spark.createDataFrame([(6,), (7,), (8,), (9,)], ["id"])
        assert_dataframe_equal(result, expected)
```

### 2. Using with pytest

```python
# Just use the spark fixture - no setup needed!
def test_with_pytest(spark):
    df = spark.range(10)
    assert df.count() == 10

# Or use other provided fixtures
def test_with_sample_data(sample_df):
    assert sample_df.count() == 10
    assert "id" in sample_df.columns
```

### 3. Test Data Generation

```python
from pyspark_unittest import MockDataBuilder

def test_with_mock_data(spark):
    df = (MockDataBuilder(spark)
          .add_column("id", "integer", sequence=True)
          .add_column("name", "string", pattern="user_{n}")
          .add_column("age", "integer", min_val=18, max_val=65)
          .add_column("score", "double", distribution="normal", mean=75, std=10)
          .build(rows=1000))

    assert df.count() == 1000
    assert df.select("age").distinct().count() > 1
```

## Core Features

### Assertion Library

```python
from pyspark_unittest import (
    assert_dataframe_equal,
    assert_schema_equal,
    assert_no_nulls,
    assert_unique,
    assert_row_count,
    assert_column_values
)

# DataFrame assertions
assert_dataframe_equal(actual_df, expected_df)
assert_approx_dataframe_equal(actual_df, expected_df, rtol=1e-5)

# Schema validations
assert_schema_equal(df1.schema, df2.schema)
assert_schema_compatible(actual.schema, expected.schema)

# Data quality checks
assert_no_nulls(df, columns=["id", "name"])
assert_unique(df, columns=["id"])
assert_row_count(df, expected=100, operator=">=")
assert_column_values(df, "age", lambda col: col.between(0, 120))
```

### Performance Testing

```python
from pyspark_unittest.extensions import benchmark, PerformanceTestCase

class TestPerformance(PerformanceTestCase):

    @benchmark(threshold_ms=1000, iterations=3)
    def test_transformation_performance(self):
        df = self.spark.range(1000000)
        result = df.filter("id % 2 == 0").count()
        # Automatically fails if mean execution time > 1000ms

    def test_compare_implementations(self):
        results = self.measure_dataframe_operation(
            df=self.spark.range(1000000),
            operation=lambda df: df.groupBy("id % 10").count(),
            iterations=5
        )
        print(f"Mean time: {results.mean_ms}ms")
```

## Configuration (Optional)

While the framework works with zero configuration, you can customize it by creating a `.pyspark-unittest.yml` file in your project root:

```yaml
spark:
  master: "local[4]"
  app_name: "MyTests"
  configs:
    spark.sql.shuffle.partitions: 4
    spark.sql.adaptive.enabled: true

testing:
  cleanup: true
  parallel: false
  temp_dir: "/tmp/spark-tests"
  log_level: "WARN"
```

Or use environment variables:
```bash
export PYSPARK_UNITTEST_MASTER="local[4]"
export PYSPARK_UNITTEST_PARALLEL=true
```

## Migration Guide

### From Existing unittest Tests

```python
# Before: Standard unittest with manual SparkSession
import unittest
from pyspark.sql import SparkSession

class TestOld(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder \
            .appName("test") \
            .master("local[*]") \
            .getOrCreate()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_something(self):
        df = self.spark.range(10)
        # ... test logic

# After: Just change the import!
from pyspark_unittest import SparkTestCase

class TestNew(SparkTestCase):
    def test_something(self):
        df = self.spark.range(10)
        # ... same test logic
```

### From Existing pytest Tests

```python
# Before: Manual fixture setup
import pytest
from pyspark.sql import SparkSession

@pytest.fixture(scope="session")
def spark():
    spark = SparkSession.builder \
        .appName("test") \
        .master("local[*]") \
        .getOrCreate()
    yield spark
    spark.stop()

def test_old(spark):
    df = spark.range(10)
    # ... test logic

# After: Just use the provided fixture!
def test_new(spark):  # spark fixture automatically available
    df = spark.range(10)
    # ... same test logic
```

## Advanced Usage

### Custom Test Base Class

```python
from pyspark_unittest import SparkTestCase

class MyCompanyTestCase(SparkTestCase):
    """Custom base class with company-specific setup."""

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        # Add company-specific configuration
        cls.spark.conf.set("spark.sql.catalog.my_catalog", "com.company.MyCatalog")

    def setUp(self):
        super().setUp()
        # Create test database for each test
        self.test_db = f"test_{self._testMethodName}"
        self.spark.sql(f"CREATE DATABASE IF NOT EXISTS {self.test_db}")
```

### Parallel Test Execution

```bash
# Run tests in parallel with pytest-xdist
pytest -n auto tests/

# Or configure in pytest.ini
[tool:pytest]
addopts = -n auto
```

### CI/CD Integration

```yaml
# GitHub Actions example
name: PySpark Tests
on: [push, pull_request]

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v2
      - uses: actions/setup-python@v2
        with:
          python-version: '3.9'

      - name: Install dependencies
        run: |
          pip install pyspark-unittest
          pip install -r requirements.txt

      - name: Run tests
        run: pytest tests/ --cov=my_package
```

## Best Practices

1. **Use appropriate scope**: Use `spark` fixture for isolated tests, `spark_class` for related tests
2. **Clean up resources**: The framework handles cleanup, but explicitly unpersist cached DataFrames
3. **Mock external dependencies**: Use MockDataBuilder instead of reading actual files in unit tests
4. **Test data quality**: Use assertion utilities to validate data quality assumptions
5. **Benchmark critical paths**: Add performance tests for business-critical transformations

## Examples

See the [examples/](examples/) directory for complete examples:

- [Basic Testing](examples/test_basic.py) - Simple transformation tests
- [Data Quality](examples/test_quality.py) - Data validation examples
- [Performance](examples/test_performance.py) - Benchmarking examples
- [Mock Data](examples/test_mock_data.py) - Test data generation

## Contributing

We welcome contributions! Please see [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines.

## Project Status

- ✅ **Stable API**: Core functionality is stable and tested
- ✅ **Production Ready**: Used in enterprise environments
- ✅ **Well Tested**: 90%+ test coverage with comprehensive test suite
- ✅ **Actively Maintained**: Regular updates and bug fixes
- ✅ **Type Safe**: Full type hints and mypy compliance
- ✅ **CI/CD**: Automated testing and deployment

## Support

- 📖 **Documentation**: [Full documentation](https://pyspark-unittest.readthedocs.io/)
- 🐛 **Bug Reports**: [GitHub Issues](https://github.com/jiazhenzhu/pyspark-unittest/issues)
- 💬 **Discussions**: [GitHub Discussions](https://github.com/jiazhenzhu/pyspark-unittest/discussions)
- 📧 **Email**: For private inquiries

## License

This project is licensed under the Apache License 2.0 - see the [LICENSE](LICENSE) file for details.

---

<div align="center">

**Built with ❤️ for the PySpark community**

[![Made with Python](https://img.shields.io/badge/Made%20with-Python-1f425f.svg)](https://www.python.org/)
[![Powered by PySpark](https://img.shields.io/badge/Powered%20by-PySpark-orange)](https://spark.apache.org/docs/latest/api/python/)
[![Tested with pytest](https://img.shields.io/badge/Tested%20with-pytest-blue)](https://pytest.org/)

</div>