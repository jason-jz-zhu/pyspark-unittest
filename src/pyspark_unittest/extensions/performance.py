"""Performance testing utilities for PySpark."""

import time
import functools
import statistics
from dataclasses import dataclass
from typing import Optional, List, Callable, Any
from contextlib import contextmanager

from pyspark.sql import DataFrame
from pyspark_unittest.core.base import SparkTestCase


@dataclass
class BenchmarkResult:
    """Result of a benchmark run."""
    name: str
    duration_ms: float
    iterations: int
    mean_ms: float
    median_ms: float
    std_ms: float
    min_ms: float
    max_ms: float
    passed: bool
    threshold_ms: Optional[float] = None

    def __str__(self) -> str:
        status = "✓ PASSED" if self.passed else "✗ FAILED"
        result = f"{self.name}: {status}\n"
        result += f"  Duration: {self.duration_ms:.2f}ms\n"
        result += f"  Iterations: {self.iterations}\n"
        result += f"  Mean: {self.mean_ms:.2f}ms, Median: {self.median_ms:.2f}ms\n"
        result += f"  Std: {self.std_ms:.2f}ms, Min: {self.min_ms:.2f}ms, Max: {self.max_ms:.2f}ms"
        if self.threshold_ms:
            result += f"\n  Threshold: {self.threshold_ms:.2f}ms"
        return result


def benchmark(
    threshold_ms: Optional[float] = None,
    iterations: int = 1,
    warmup: int = 0,
    name: Optional[str] = None
):
    """
    Decorator for benchmarking test methods.

    Args:
        threshold_ms: Maximum allowed execution time in milliseconds
        iterations: Number of iterations to run for statistics
        warmup: Number of warmup iterations (not counted in results)
        name: Custom name for the benchmark

    Example:
        @benchmark(threshold_ms=1000, iterations=3)
        def test_transformation(self):
            df = self.spark.range(1000000)
            result = df.filter("id % 2 == 0").count()
    """
    def decorator(func):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            benchmark_name = name or func.__name__

            # Run warmup iterations
            for _ in range(warmup):
                func(*args, **kwargs)

            # Run benchmark iterations
            times = []
            for _ in range(iterations):
                start = time.perf_counter()
                result = func(*args, **kwargs)
                end = time.perf_counter()
                times.append((end - start) * 1000)  # Convert to ms

            # Calculate statistics
            total_ms = sum(times)
            mean_ms = statistics.mean(times)
            median_ms = statistics.median(times)
            std_ms = statistics.stdev(times) if len(times) > 1 else 0
            min_ms = min(times)
            max_ms = max(times)

            # Check threshold
            passed = True
            if threshold_ms is not None:
                passed = mean_ms <= threshold_ms

            # Create result
            benchmark_result = BenchmarkResult(
                name=benchmark_name,
                duration_ms=total_ms,
                iterations=iterations,
                mean_ms=mean_ms,
                median_ms=median_ms,
                std_ms=std_ms,
                min_ms=min_ms,
                max_ms=max_ms,
                passed=passed,
                threshold_ms=threshold_ms
            )

            # Print result
            print(f"\n{benchmark_result}")

            # Fail test if threshold exceeded
            if not passed:
                raise AssertionError(
                    f"Performance threshold exceeded: {mean_ms:.2f}ms > {threshold_ms}ms"
                )

            return result

        return wrapper
    return decorator


@contextmanager
def measure_time(name: str = "Operation"):
    """
    Context manager for measuring execution time.

    Example:
        with measure_time("DataFrame transformation"):
            df = spark.range(1000000)
            result = df.filter("id % 2 == 0").count()
    """
    start = time.perf_counter()
    yield
    end = time.perf_counter()
    duration_ms = (end - start) * 1000
    print(f"{name} took {duration_ms:.2f}ms")


class PerformanceTestCase(SparkTestCase):
    """
    Base test class with performance testing utilities.

    Extends SparkTestCase with additional methods for performance testing.
    """

    def measure_dataframe_operation(
        self,
        df: DataFrame,
        operation: Callable[[DataFrame], Any],
        iterations: int = 3,
        cache: bool = True
    ) -> BenchmarkResult:
        """
        Measure performance of a DataFrame operation.

        Args:
            df: Input DataFrame
            operation: Function that takes DataFrame and returns result
            iterations: Number of iterations to run
            cache: Whether to cache the DataFrame before measuring

        Returns:
            BenchmarkResult with performance metrics
        """
        # Cache DataFrame if requested
        if cache:
            df.cache()
            df.count()  # Force cache

        times = []
        for _ in range(iterations):
            start = time.perf_counter()
            result = operation(df)

            # Force evaluation if result is a DataFrame
            if isinstance(result, DataFrame):
                result.count()

            end = time.perf_counter()
            times.append((end - start) * 1000)

        # Unpersist if we cached
        if cache:
            df.unpersist()

        # Calculate statistics
        return BenchmarkResult(
            name="DataFrame operation",
            duration_ms=sum(times),
            iterations=iterations,
            mean_ms=statistics.mean(times),
            median_ms=statistics.median(times),
            std_ms=statistics.stdev(times) if len(times) > 1 else 0,
            min_ms=min(times),
            max_ms=max(times),
            passed=True
        )

    def assert_performance_regression(
        self,
        current: BenchmarkResult,
        baseline: BenchmarkResult,
        tolerance: float = 0.1
    ):
        """
        Assert that current performance hasn't regressed vs baseline.

        Args:
            current: Current benchmark result
            baseline: Baseline benchmark result
            tolerance: Allowed regression percentage (0.1 = 10%)

        Raises:
            AssertionError: If performance regression detected
        """
        regression = (current.mean_ms - baseline.mean_ms) / baseline.mean_ms

        if regression > tolerance:
            raise AssertionError(
                f"Performance regression detected: {regression:.1%} "
                f"(current: {current.mean_ms:.2f}ms, baseline: {baseline.mean_ms:.2f}ms)"
            )

    def profile_dataframe_operation(
        self,
        df: DataFrame,
        operation: Callable[[DataFrame], DataFrame]
    ) -> dict:
        """
        Profile a DataFrame operation for detailed metrics.

        Args:
            df: Input DataFrame
            operation: Function that transforms the DataFrame

        Returns:
            Dictionary with profiling metrics
        """
        # Get initial metrics
        initial_partitions = df.rdd.getNumPartitions()

        # Execute operation
        start = time.perf_counter()
        result_df = operation(df)

        # Force execution and collect metrics
        result_count = result_df.count()
        end = time.perf_counter()

        # Collect profiling data
        return {
            "duration_ms": (end - start) * 1000,
            "input_partitions": initial_partitions,
            "output_partitions": result_df.rdd.getNumPartitions(),
            "output_count": result_count,
            "plan": result_df.explain(mode="formatted")
        }


def compare_implementations(
    spark,
    implementations: dict,
    input_generator: Callable,
    iterations: int = 3
) -> dict:
    """
    Compare performance of multiple implementations.

    Args:
        spark: SparkSession
        implementations: Dict of {name: function} to compare
        input_generator: Function that generates input DataFrame
        iterations: Number of iterations per implementation

    Returns:
        Dict of {name: BenchmarkResult}

    Example:
        results = compare_implementations(
            spark,
            {
                "naive": naive_implementation,
                "optimized": optimized_implementation
            },
            lambda: spark.range(1000000)
        )
    """
    results = {}

    for name, impl in implementations.items():
        # Generate fresh input for each implementation
        input_df = input_generator()

        times = []
        for _ in range(iterations):
            start = time.perf_counter()
            result = impl(input_df)

            # Force evaluation
            if isinstance(result, DataFrame):
                result.count()

            end = time.perf_counter()
            times.append((end - start) * 1000)

        results[name] = BenchmarkResult(
            name=name,
            duration_ms=sum(times),
            iterations=iterations,
            mean_ms=statistics.mean(times),
            median_ms=statistics.median(times),
            std_ms=statistics.stdev(times) if len(times) > 1 else 0,
            min_ms=min(times),
            max_ms=max(times),
            passed=True
        )

    # Print comparison
    print("\nPerformance Comparison:")
    print("=" * 50)
    for name, result in sorted(results.items(), key=lambda x: x[1].mean_ms):
        print(f"{name}: {result.mean_ms:.2f}ms (±{result.std_ms:.2f}ms)")

    return results