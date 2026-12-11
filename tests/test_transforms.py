"""Unit tests for src/transforms.py on a 5-row hand-made sample.

The sample deliberately contains the problems found during profiling:
a duplicated crime (id 1), a blank persistent_id and no outcome (ASB, id 2),
and a non-ASB crime with no outcome yet (id 3).
"""
from pyspark.sql import functions as F

from src.transforms import build_star, clean_crimes, quality_checks, to_documents


def by_id(df, key="crime_id"):
    return {r[key]: r for r in df.collect()}


def test_duplicates_removed(raw):
    clean = clean_crimes(raw)
    assert raw.count() == 5
    assert clean.count() == 4


def test_blank_persistent_id_becomes_null(raw):
    rows = by_id(clean_crimes(raw))
    assert rows[2]["persistent_id"] is None
    assert rows[1]["persistent_id"] == "abc1"


def test_outcome_filled_by_rule(raw):
    rows = by_id(clean_crimes(raw))
    assert rows[1]["outcome"] == "Unable to prosecute suspect"   # real outcome kept
    assert rows[2]["outcome"] == "Not applicable (ASB)"          # ASB never has one
    assert rows[3]["outcome"] == "Unknown"                       # crime with no outcome yet


def test_types_fixed(raw):
    row = by_id(clean_crimes(raw))[1]
    assert isinstance(row["lat"], float) and isinstance(row["lng"], float)
    assert str(row["month_start"]) == "2026-10-01"
    assert str(row["outcome_month"]) == "2026-11-01"


def test_quality_checks_pass_on_clean_data(raw):
    assert all(quality_checks(clean_crimes(raw)).values())


def test_quality_checks_catch_bad_coordinates(raw):
    bad = clean_crimes(raw).withColumn("lat", F.lit(0.0))   # middle of the Atlantic
    assert quality_checks(bad)["coords inside UK"] is False


def test_quality_checks_catch_duplicates(raw):
    clean = clean_crimes(raw)
    assert quality_checks(clean.unionByName(clean))["crime_id unique"] is False


def test_star_schema_keeps_every_crime(raw):
    clean = clean_crimes(raw)
    star = build_star(clean)
    assert star["fact_crime"].count() == clean.count()          # joins must not drop rows
    assert star["dim_location"].count() == 3                    # streets 100, 200, 300
    assert star["dim_category"].count() == 4


def test_month_key_format(raw):
    keys = {r["month_key"] for r in build_star(clean_crimes(raw))["dim_month"].collect()}
    assert keys == {202609, 202610}


def test_category_display_name(raw):
    names = {r["category"]: r["category_name"] for r in build_star(clean_crimes(raw))["dim_category"].collect()}
    assert names["anti-social-behaviour"] == "Anti Social Behaviour"


def test_documents_use_geojson_lng_lat_order(raw):
    doc = by_id(to_documents(clean_crimes(raw)), key="_id")[4]
    assert doc["location"]["type"] == "Point"
    assert list(doc["location"]["coordinates"]) == [-2.9916, 53.4084]   # [lng, lat], not [lat, lng]
    assert doc["month"] == "2026-09"
