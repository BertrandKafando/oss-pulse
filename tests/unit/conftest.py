import os
import sys
from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    # Use the jars bundled with the pinned pip `pyspark`, not a machine-wide Spark install
    # whose version may differ (mismatched jars fail with "'JavaPackage' object is not callable").
    os.environ.pop("SPARK_HOME", None)
    # Python workers must run the venv interpreter (on Windows `python` on PATH may differ).
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    os.environ.setdefault("PYARROW_IGNORE_TIMEZONE", "1")
    session = (
        SparkSession.builder.master("local[1]")
        .appName("oss-pulse-unit-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()
