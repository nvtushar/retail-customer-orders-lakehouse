"""Logging, decorators and DataFrame helpers."""

import logging
import time
from functools import wraps

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def get_logger(name: str = "RetailLakehouse"):
    """Create a reusable application logger."""
    logger = logging.getLogger(name)

    if not logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(
            logging.Formatter(
                "%(asctime)s | %(levelname)s | %(name)s | %(message)s"
            )
        )
        logger.addHandler(handler)

    logger.setLevel(logging.INFO)
    return logger


def retry(
    max_attempts: int = 3,
    delay_seconds: int = 1
):
    """Retry an operation after an exception."""
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            logger = get_logger(func.__module__)

            for attempt in range(1, max_attempts + 1):
                try:
                    logger.info(
                        "Attempt %s of %s for %s",
                        attempt, max_attempts, func.__name__
                    )
                    return func(*args, **kwargs)

                except Exception:
                    logger.exception(
                        "Attempt %s failed for %s",
                        attempt, func.__name__
                    )

                    if attempt == max_attempts:
                        raise

                    time.sleep(delay_seconds)

        return wrapper
    return decorator


def log_execution(func):
    """Log the start, duration and failure of a function call."""
    @wraps(func)
    def wrapper(*args, **kwargs):
        logger = get_logger()
        start_time = time.time()
        logger.info("Starting function: %s", func.__name__)

        try:
            result = func(*args, **kwargs)
        except Exception:
            logger.exception("Function failed: %s", func.__name__)
            raise

        logger.info(
            "Completed function: %s | Execution time: %.4f seconds",
            func.__name__, time.time() - start_time
        )
        return result

    return wrapper


def validate_required_columns(df: DataFrame, required_columns: list) -> bool:
    """Raise ValueError if any required column is missing."""
    missing = [name for name in required_columns if name not in df.columns]
    if missing:
        raise ValueError(f"Missing required columns: {missing}")
    return True


def standardize_string_columns(df: DataFrame, columns: list) -> DataFrame:
    """Trim and upper-case the selected columns that exist."""
    for name in columns:
        if name in df.columns:
            df = df.withColumn(name, F.upper(F.trim(F.col(name))))
    return df
