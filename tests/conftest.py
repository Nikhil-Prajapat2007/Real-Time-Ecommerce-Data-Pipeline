"""Shared pytest fixtures for PySpark unit tests."""

from __future__ import annotations

import os
import sys

import pytest
from pyspark.sql import SparkSession

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

# Ensure Spark workers use the active Python interpreter (avoids Windows Store alias issues)
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


@pytest.fixture(scope="session")
def spark():
    """Create a local single-threaded SparkSession for unit tests."""
    session = (
        SparkSession.builder.appName("EcommercePipelineTests")
        .master("local[1]")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
