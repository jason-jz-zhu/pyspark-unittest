"""Configuration management for PySpark unit tests."""

import os
from pathlib import Path
from typing import Dict, Any, Optional
import yaml
from dataclasses import dataclass, field


@dataclass
class SparkConfig:
    """Spark session configuration."""

    master: str = "local[*]"
    app_name: str = "PySpark-UnitTest"
    configs: Dict[str, Any] = field(default_factory=lambda: {
        "spark.sql.shuffle.partitions": "2",
        "spark.sql.adaptive.enabled": "false",
        "spark.ui.showConsoleProgress": "false",
        "spark.sql.session.timeZone": "UTC",
    })


@dataclass
class TestingConfig:
    """Testing configuration."""

    cleanup: bool = True
    parallel: bool = False
    coverage: bool = False
    temp_dir: Optional[str] = None
    log_level: str = "WARN"


@dataclass
class Config:
    """Main configuration class for PySpark unit tests."""

    spark: SparkConfig = field(default_factory=SparkConfig)
    testing: TestingConfig = field(default_factory=TestingConfig)

    @classmethod
    def load(cls, config_path: Optional[Path] = None) -> "Config":
        """
        Load configuration from file or use defaults.

        Args:
            config_path: Optional path to configuration file.
                        If not provided, looks for .pyspark-unittest.yml
                        in current directory and parent directories.

        Returns:
            Config instance with loaded or default values.
        """
        if config_path is None:
            config_path = cls._find_config_file()

        if config_path and config_path.exists():
            with open(config_path, 'r') as f:
                config_dict = yaml.safe_load(f) or {}
        else:
            config_dict = {}

        # Merge with environment variables
        config_dict = cls._merge_env_vars(config_dict)

        return cls._from_dict(config_dict)

    @staticmethod
    def _find_config_file() -> Optional[Path]:
        """Find configuration file in current or parent directories."""
        current = Path.cwd()
        config_names = ['.pyspark-unittest.yml', '.pyspark-unittest.yaml']

        for _ in range(5):  # Check up to 5 levels up
            for name in config_names:
                config_path = current / name
                if config_path.exists():
                    return config_path
            if current.parent == current:
                break
            current = current.parent

        return None

    @staticmethod
    def _merge_env_vars(config_dict: Dict[str, Any]) -> Dict[str, Any]:
        """Merge environment variables into configuration."""
        # Support SPARK_* environment variables
        spark_configs = config_dict.setdefault('spark', {}).setdefault('configs', {})

        for key, value in os.environ.items():
            if key.startswith('SPARK_'):
                spark_key = key.lower().replace('_', '.')
                if spark_key not in spark_configs:
                    spark_configs[spark_key] = value

        # Support PYSPARK_UNITTEST_* environment variables
        if 'PYSPARK_UNITTEST_MASTER' in os.environ:
            config_dict.setdefault('spark', {})['master'] = os.environ['PYSPARK_UNITTEST_MASTER']

        if 'PYSPARK_UNITTEST_PARALLEL' in os.environ:
            config_dict.setdefault('testing', {})['parallel'] = \
                os.environ['PYSPARK_UNITTEST_PARALLEL'].lower() == 'true'

        return config_dict

    @classmethod
    def _from_dict(cls, config_dict: Dict[str, Any]) -> "Config":
        """Create Config instance from dictionary."""
        spark_dict = config_dict.get('spark', {})
        testing_dict = config_dict.get('testing', {})

        spark_config = SparkConfig(
            master=spark_dict.get('master', SparkConfig.master),
            app_name=spark_dict.get('app_name', SparkConfig.app_name),
            configs={**SparkConfig().configs, **spark_dict.get('configs', {})}
        )

        testing_config = TestingConfig(
            cleanup=testing_dict.get('cleanup', TestingConfig.cleanup),
            parallel=testing_dict.get('parallel', TestingConfig.parallel),
            coverage=testing_dict.get('coverage', TestingConfig.coverage),
            temp_dir=testing_dict.get('temp_dir', TestingConfig.temp_dir),
            log_level=testing_dict.get('log_level', TestingConfig.log_level)
        )

        return cls(spark=spark_config, testing=testing_config)