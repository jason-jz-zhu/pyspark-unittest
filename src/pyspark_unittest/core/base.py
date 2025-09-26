"""Base test class for PySpark unit tests."""

import unittest
import tempfile
import shutil
from typing import Optional, Any
from pathlib import Path

from pyspark.sql import SparkSession, DataFrame
from pyspark_unittest.core.session import SparkSessionManager
from pyspark_unittest.core.config import Config


class SparkTestCase(unittest.TestCase):
    """
    Base test class for PySpark unit tests.

    Automatically manages SparkSession lifecycle and provides utilities
    for testing PySpark applications.

    Example:
        class TestMyTransformation(SparkTestCase):
            def test_simple_transformation(self):
                df = self.spark.range(10)
                result = df.filter("id > 5")
                self.assertEqual(result.count(), 4)
    """

    spark: SparkSession
    config: Config
    _temp_dir: Optional[Path] = None

    @classmethod
    def setUpClass(cls) -> None:
        """Set up SparkSession for the test class."""
        super().setUpClass()

        # Load configuration
        cls.config = Config.load()

        # Get or create SparkSession for this test class
        cls.spark = SparkSessionManager.get_or_create(
            session_id=cls.__name__,
            config=cls.config
        )

    @classmethod
    def tearDownClass(cls) -> None:
        """Clean up SparkSession after all tests in the class."""
        super().tearDownClass()

        # Only stop session if cleanup is enabled
        if cls.config.testing.cleanup:
            SparkSessionManager.stop(cls.__name__)

    def setUp(self) -> None:
        """Set up before each test method."""
        super().setUp()

        # Create temporary directory for test
        if self.config.testing.temp_dir:
            self._temp_dir = Path(self.config.testing.temp_dir) / self._testMethodName
        else:
            self._temp_dir = Path(tempfile.mkdtemp(prefix=f"pyspark_test_{self._testMethodName}_"))

        self._temp_dir.mkdir(parents=True, exist_ok=True)

    def tearDown(self) -> None:
        """Clean up after each test method."""
        super().tearDown()

        # Clean up temporary directory
        if self._temp_dir and self._temp_dir.exists() and self.config.testing.cleanup:
            try:
                shutil.rmtree(self._temp_dir)
            except Exception:
                pass  # Best effort cleanup

        # Clear cache to prevent memory issues in long test runs
        if hasattr(self, 'spark'):
            self.spark.catalog.clearCache()

    @property
    def temp_dir(self) -> Path:
        """Get the temporary directory for this test."""
        if self._temp_dir is None:
            raise RuntimeError("temp_dir not available - setUp not called")
        return self._temp_dir

    def create_dataframe(self, data: list, schema: Any = None) -> DataFrame:
        """
        Create a DataFrame from data.

        Args:
            data: List of tuples or list of dicts
            schema: Optional schema (StructType or list of column names)

        Returns:
            DataFrame created from the data
        """
        if schema is not None:
            return self.spark.createDataFrame(data, schema=schema)
        return self.spark.createDataFrame(data)

    def assert_dataframe_equal(
        self,
        actual: DataFrame,
        expected: DataFrame,
        check_row_order: bool = False,
        rtol: float = 0.0,
        atol: float = 0.0
    ) -> None:
        """
        Assert that two DataFrames are equal.

        Args:
            actual: Actual DataFrame
            expected: Expected DataFrame
            check_row_order: Whether to check row order
            rtol: Relative tolerance for float comparisons
            atol: Absolute tolerance for float comparisons
        """
        # Import here to avoid circular dependency
        from pyspark_unittest.assertions.dataframe import assert_dataframe_equal

        assert_dataframe_equal(
            actual=actual,
            expected=expected,
            check_row_order=check_row_order,
            rtol=rtol,
            atol=atol
        )

    def read_json(self, path: str, **kwargs) -> DataFrame:
        """Read JSON file from test resources."""
        return self.spark.read.json(str(self.temp_dir / path), **kwargs)

    def read_csv(self, path: str, **kwargs) -> DataFrame:
        """Read CSV file from test resources."""
        return self.spark.read.csv(str(self.temp_dir / path), **kwargs)

    def read_parquet(self, path: str, **kwargs) -> DataFrame:
        """Read Parquet file from test resources."""
        return self.spark.read.parquet(str(self.temp_dir / path), **kwargs)

    def write_json(self, df: DataFrame, path: str, **kwargs) -> None:
        """Write DataFrame to JSON in temp directory."""
        df.write.json(str(self.temp_dir / path), **kwargs)

    def write_csv(self, df: DataFrame, path: str, **kwargs) -> None:
        """Write DataFrame to CSV in temp directory."""
        df.write.csv(str(self.temp_dir / path), **kwargs)

    def write_parquet(self, df: DataFrame, path: str, **kwargs) -> None:
        """Write DataFrame to Parquet in temp directory."""
        df.write.parquet(str(self.temp_dir / path), **kwargs)