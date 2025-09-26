# Changelog

All notable changes to the PySpark UnitTest Framework will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Initial release preparation
- Complete CI/CD pipeline setup
- Comprehensive testing infrastructure

## [0.1.0] - 2025-01-XX

### Added

#### Core Features
- **SparkTestCase**: Base test class with automatic SparkSession management
- **Pytest Plugin**: Seamless pytest integration with `spark` and `sample_df` fixtures
- **Zero Configuration**: Works out of the box with sensible defaults
- **Flexible Configuration**: Support for `.pyspark-unittest.yml` config files and environment variables

#### Assertion Library
- `assert_dataframe_equal()`: Compare DataFrames with flexible options
- `assert_approx_dataframe_equal()`: Compare DataFrames with tolerance for floating point values
- `assert_schema_equal()`: Validate DataFrame schemas
- `assert_schema_compatible()`: Check schema compatibility
- `assert_no_nulls()`: Validate no null values in specified columns
- `assert_unique()`: Ensure uniqueness constraints
- `assert_row_count()`: Validate row counts with operators (=, >, <, >=, <=)
- `assert_column_values()`: Apply custom validation functions to columns

#### Data Generation
- **MockDataBuilder**: Fluent API for generating test data
- Support for various data types: integers, strings, doubles, dates
- Pattern-based string generation with placeholders
- Statistical distributions for numeric data (normal, uniform)
- Sequence generation for incremental data
- Custom value lists for categorical data

#### Performance Testing
- **PerformanceTestCase**: Base class for performance testing
- `@benchmark` decorator with configurable thresholds
- Execution time measurement with statistical analysis
- Memory usage tracking
- Spark operation profiling

#### Extensions
- **Performance Monitoring**: Built-in benchmarking capabilities
- **Streaming Support**: Utilities for testing streaming applications (optional)
- **ML Support**: Helpers for testing machine learning pipelines (optional)

### Technical Infrastructure

#### Build & Distribution
- Modern Python packaging with `pyproject.toml`
- Support for Python 3.8, 3.9, 3.10, 3.11
- PEP 561 compliance with `py.typed` marker
- Comprehensive MANIFEST.in for package inclusion
- setuptools-based build system with wheel support

#### Testing & Quality
- Comprehensive test suite with 90%+ coverage
- Multiple test categories: unit, integration, performance
- pytest markers for test organization
- tox configuration for multi-Python testing
- Type checking with mypy
- Code formatting with Black
- Linting with flake8
- Import sorting with isort

#### CI/CD
- **CircleCI**: Primary CI/CD pipeline
  - Multi-Python version testing (3.8-3.11)
  - Code quality checks
  - Integration and performance tests
  - Automated PyPI publishing on tags
  - Test and production PyPI environments
- **GitHub Actions**: Backup CI/CD system
  - Parallel testing across Python versions
  - Codecov integration for coverage reporting
  - Automated package publishing
  - Build artifact management

#### Development Tools
- **Makefile**: Common development tasks automation
- **tox.ini**: Multi-environment testing configuration
- Comprehensive `.gitignore` for Python projects
- Development dependency management
- Pre-commit hook support

#### Documentation
- **README.md**: Comprehensive usage guide with examples
- **CONTRIBUTING.md**: Detailed contribution guidelines
- **CHANGELOG.md**: Version history and feature tracking
- API documentation with Google-style docstrings
- Type hints for all public APIs

### Dependencies
- **Core Dependencies**:
  - pyspark >= 3.5.0
  - pytest >= 7.0.0
  - pandas >= 1.3.0
  - pyyaml >= 6.0
  - typing-extensions >= 4.0.0

- **Development Dependencies**:
  - black >= 22.0.0 (code formatting)
  - flake8 >= 5.0.0 (linting)
  - mypy >= 0.990 (type checking)
  - pytest-cov >= 4.0.0 (coverage reporting)
  - pytest-xdist >= 3.0.0 (parallel testing)

- **Optional Dependencies**:
  - **Performance**: memory-profiler, psutil
  - **Streaming**: kafka-python
  - **ML**: scikit-learn, numpy

### Compatibility
- **Python**: 3.8, 3.9, 3.10, 3.11
- **PySpark**: 3.5.0+
- **Operating Systems**: Linux, macOS, Windows
- **Java**: 11+ (required for PySpark)

### Migration Support
- **From unittest**: Drop-in replacement for manual SparkSession setup
- **From pytest**: Automatic fixture registration with existing test patterns
- **Legacy compatibility**: setup.py provided for tools not supporting PEP 518

## Release Notes for v0.1.0

This is the initial release of the PySpark UnitTest Framework, providing a comprehensive, enterprise-ready testing solution for PySpark applications.

### Key Highlights
- **Zero Configuration**: Install and start testing immediately
- **True Plugin Architecture**: No changes to existing project structure required
- **Rich Assertion Library**: 8+ specialized assertion functions for DataFrames and schemas
- **Advanced Data Generation**: Fluent API with statistical distributions and patterns
- **Performance Testing**: Built-in benchmarking with configurable thresholds
- **Enterprise Ready**: Proper resource management, type safety, and comprehensive testing

### Getting Started
```bash
pip install pyspark-unittest
```

### Quick Example
```python
from pyspark_unittest import SparkTestCase, assert_dataframe_equal

class TestMyTransformation(SparkTestCase):
    def test_simple_transformation(self):
        df = self.spark.range(10)
        result = df.filter("id > 5")

        expected = self.spark.createDataFrame([(6,), (7,), (8,), (9,)], ["id"])
        assert_dataframe_equal(result, expected)
```

---

## Future Roadmap

### Planned for v0.2.0
- Delta Lake testing utilities
- Improved streaming test support
- Enhanced performance profiling
- Additional assertion functions

### Planned for v0.3.0
- Jupyter notebook testing support
- Enhanced ML pipeline testing
- Custom data generators
- Advanced mocking capabilities

---

*Note: This changelog follows [Keep a Changelog](https://keepachangelog.com/) format. Each version includes Added, Changed, Deprecated, Removed, Fixed, and Security sections as applicable.*