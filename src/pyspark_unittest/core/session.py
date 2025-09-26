"""SparkSession management for unit tests."""

import atexit
import logging
from typing import Optional, Dict, Any
from threading import Lock

from pyspark.sql import SparkSession
from pyspark_unittest.core.config import Config


logger = logging.getLogger(__name__)


class SparkSessionManager:
    """
    Manages SparkSession lifecycle for tests.

    Uses a singleton pattern to share SparkSession across tests in the same
    test class for performance, while ensuring proper cleanup.
    """

    _instance: Optional["SparkSessionManager"] = None
    _lock = Lock()
    _sessions: Dict[str, SparkSession] = {}
    _config: Optional[Config] = None

    def __new__(cls):
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    atexit.register(cls._instance.cleanup_all)
        return cls._instance

    @classmethod
    def get_or_create(
        cls,
        session_id: str = "default",
        config: Optional[Config] = None
    ) -> SparkSession:
        """
        Get or create a SparkSession for the given session ID.

        Args:
            session_id: Unique identifier for the session (usually test class name)
            config: Configuration for the session

        Returns:
            SparkSession instance
        """
        manager = cls()

        if session_id not in manager._sessions:
            if config is None:
                config = Config.load()

            manager._config = config
            manager._sessions[session_id] = manager._create_session(session_id, config)
            logger.info(f"Created SparkSession for {session_id}")

        return manager._sessions[session_id]

    def _create_session(self, session_id: str, config: Config) -> SparkSession:
        """Create a new SparkSession with the given configuration."""
        builder = SparkSession.builder \
            .master(config.spark.master) \
            .appName(f"{config.spark.app_name}-{session_id}")

        # Apply Spark configurations
        for key, value in config.spark.configs.items():
            builder = builder.config(key, value)

        # Set log level
        spark = builder.getOrCreate()
        spark.sparkContext.setLogLevel(config.testing.log_level)

        return spark

    @classmethod
    def stop(cls, session_id: str = "default") -> None:
        """
        Stop a specific SparkSession.

        Args:
            session_id: Identifier of the session to stop
        """
        manager = cls()
        if session_id in manager._sessions:
            try:
                manager._sessions[session_id].stop()
                logger.info(f"Stopped SparkSession for {session_id}")
            except Exception as e:
                logger.warning(f"Error stopping SparkSession {session_id}: {e}")
            finally:
                del manager._sessions[session_id]

    @classmethod
    def cleanup_all(cls) -> None:
        """Clean up all active SparkSessions."""
        if cls._instance is not None:
            manager = cls._instance
            session_ids = list(manager._sessions.keys())
            for session_id in session_ids:
                cls.stop(session_id)
            logger.info("Cleaned up all SparkSessions")

    @classmethod
    def reset(cls) -> None:
        """Reset the manager, stopping all sessions."""
        cls.cleanup_all()
        cls._instance = None


class SparkSessionContextManager:
    """
    Context manager for SparkSession lifecycle.

    Usage:
        with SparkSessionContextManager() as spark:
            df = spark.range(10)
            # ... do work
    """

    def __init__(self, session_id: str = "context", config: Optional[Config] = None):
        self.session_id = session_id
        self.config = config
        self.spark: Optional[SparkSession] = None

    def __enter__(self) -> SparkSession:
        """Enter the context and return SparkSession."""
        self.spark = SparkSessionManager.get_or_create(self.session_id, self.config)
        return self.spark

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Exit the context and clean up SparkSession."""
        if self.spark:
            SparkSessionManager.stop(self.session_id)