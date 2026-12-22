import sys
from pathlib import Path

import pytest

# ให้ import transforms ได้ทั้งบนเครื่อง (spark/jobs) และใน container (/opt/project/jobs)
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs"))


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[1]").appName("pytest")
         .config("spark.sql.shuffle.partitions", "1")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
    yield s
    s.stop()
