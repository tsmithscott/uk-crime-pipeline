"""Transformations for the UK crime pipeline.

Pure functions: DataFrame in, DataFrame out. No file paths and no SparkSession
inside, so the same code runs in Databricks and in local pytest.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

ASB = "anti-social-behaviour"
UK_LAT = (49.8, 60.9)
UK_LNG = (-8.7, 1.8)


def clean_crimes(raw: DataFrame) -> DataFrame:
    """Bronze (raw API JSON) -> silver: flatten, fix types, fill outcomes, de-duplicate."""
    return (raw.select(
            F.col("id").alias("crime_id"),
            F.when(F.col("persistent_id") == "", None)
             .otherwise(F.col("persistent_id")).alias("persistent_id"),        # blank -> null
            "city",
            F.to_date(F.concat("month", F.lit("-01"))).alias("month_start"),   # "2026-10" -> 2026-10-01
            "category",
            F.col("location.latitude").cast("double").alias("lat"),            # text -> number
            F.col("location.longitude").cast("double").alias("lng"),
            F.col("location.street.id").alias("street_id"),
            F.col("location.street.name").alias("street_name"),
            "location_type",
            F.coalesce(F.col("outcome_status.category"),                       # first non-null wins
                       F.when(F.col("category") == ASB, F.lit("Not applicable (ASB)")),
                       F.lit("Unknown")).alias("outcome"),
            F.to_date(F.concat("outcome_status.date", F.lit("-01"))).alias("outcome_month"),
        )
        .dropDuplicates(["crime_id"]))                                         # idempotent re-loads


def quality_checks(clean: DataFrame) -> dict:
    """Return {check name: passed?}. The pipeline stops if any is False."""
    return {
        "no null crime_id": clean.filter(F.col("crime_id").isNull()).count() == 0,
        "crime_id unique": clean.count() == clean.select("crime_id").distinct().count(),
        "coords inside UK": clean.filter(~F.col("lat").between(*UK_LAT)
                                         | ~F.col("lng").between(*UK_LNG)).count() == 0,
        "outcome filled": clean.filter(F.col("outcome").isNull()).count() == 0,
    }


def build_star(silver: DataFrame) -> dict:
    """Silver -> gold star schema: four dimensions and one fact table."""
    rank = lambda col: F.dense_rank().over(Window.orderBy(col))   # 1, 2, 3... surrogate keys
    month_key = F.year("month_start") * 100 + F.month("month_start")   # 2026-10-01 -> 202610

    dim_category = (silver.select("category").distinct()
        .withColumn("category_key", rank("category"))
        .withColumn("category_name", F.initcap(F.regexp_replace("category", "-", " "))))
    dim_outcome = silver.select("outcome").distinct().withColumn("outcome_key", rank("outcome"))
    dim_month = (silver.select("month_start").distinct()
        .withColumn("month_key", month_key)
        .withColumn("year", F.year("month_start"))
        .withColumn("month_name", F.date_format("month_start", "MMMM")))
    dim_location = (silver.groupBy(F.col("street_id").alias("location_key"))
        .agg(F.first("street_name").alias("street_name"), F.first("city").alias("city"),
             F.first("lat").alias("lat"), F.first("lng").alias("lng")))
    fact_crime = (silver
        .join(dim_category, "category").join(dim_outcome, "outcome")
        .withColumn("month_key", month_key)
        .select("crime_id", "persistent_id", "month_key", "category_key",
                F.col("street_id").alias("location_key"), "outcome_key", "lat", "lng"))

    return {"dim_category": dim_category, "dim_outcome": dim_outcome, "dim_month": dim_month,
            "dim_location": dim_location, "fact_crime": fact_crime}


def to_documents(silver: DataFrame) -> DataFrame:
    """Silver -> denormalised MongoDB documents with a GeoJSON point."""
    return silver.select(
        F.col("crime_id").alias("_id"),
        "persistent_id", "city", "category", "outcome", "street_name",
        F.date_format("month_start", "yyyy-MM").alias("month"),
        F.date_format("outcome_month", "yyyy-MM").alias("outcome_month"),
        F.struct(F.lit("Point").alias("type"),
                 F.array("lng", "lat").alias("coordinates")).alias("location"))   # GeoJSON is [lng, lat]
