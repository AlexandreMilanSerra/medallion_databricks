import shutil
import subprocess

import pytest


def _java_available() -> bool:
    # macOS ships a /usr/bin/java stub that exists even when no JDK is installed
    if shutil.which("java") is None:
        return False
    return subprocess.run(["java", "-version"], capture_output=True).returncode == 0


@pytest.fixture(scope="session")
def spark():
    """Local SparkSession for transform tests. Skipped when Java is not installed."""
    if not _java_available():
        pytest.skip("Java is not installed, Spark tests run in CI")
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]")
        .appName("medallion-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()
