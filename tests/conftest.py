import os

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    # On Databricks, use the notebook's own session and leave it running.
    if "DATABRICKS_RUNTIME_VERSION" in os.environ:
        yield SparkSession.builder.getOrCreate()
        return

    # ANSI mode is on for serverless compute, so match it locally.
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("RetailLakehouseUnitTests")
        .config("spark.sql.ansi.enabled", "true")
        .getOrCreate()
    )
    yield session
    session.stop()
