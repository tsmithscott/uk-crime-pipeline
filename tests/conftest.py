import json
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # make `src` importable

FIXTURE = Path(__file__).parent / "fixtures" / "raw_sample.json"


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("tests")
         .config("spark.ui.enabled", "false")
         .config("spark.sql.shuffle.partitions", "1")   # tiny data: keep it fast
         .getOrCreate())
    yield s
    s.stop()


@pytest.fixture
def raw(spark):
    """Raw rows shaped like the police API JSON, plus the city/month folder columns."""
    rows = json.loads(FIXTURE.read_text())
    return spark.read.json(spark.sparkContext.parallelize([json.dumps(r) for r in rows]))
