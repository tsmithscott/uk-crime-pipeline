# Databricks notebook source
from pyspark.sql import functions as F

RAW = "abfss://raw@stgmcrime12729.dfs.core.windows.net/street_crime/"
CURATED = "abfss://curated@stgmcrime12729.dfs.core.windows.net/"

raw = spark.read.option("multiLine", True).json(RAW)

clean = (raw.select(
        F.col("id").alias("crime_id"),
        F.when(F.col("persistent_id") == "", None).otherwise(F.col("persistent_id")).alias("persistent_id"),  # blank -> null
        "city",
        F.to_date(F.concat("month", F.lit("-01"))).alias("month_start"),        # "2026-10" -> date 2026-10-01
        "category",
        F.col("location.latitude").cast("double").alias("lat"),                 # text -> number
        F.col("location.longitude").cast("double").alias("lng"),
        F.col("location.street.id").alias("street_id"),
        F.col("location.street.name").alias("street_name"),
        "location_type",
        F.coalesce(F.col("outcome_status.category"),                            # first non-null wins
                   F.when(F.col("category") == "anti-social-behaviour", F.lit("Not applicable (ASB)")),
                   F.lit("Unknown")).alias("outcome"),
        F.to_date(F.concat("outcome_status.date", F.lit("-01"))).alias("outcome_month"),
    )                                                                           # context + location_subtype not selected = dropped
    .dropDuplicates(["crime_id"]))                                              # idempotent

# Data quality checks: stop the pipeline rather than load bad data
checks = {
    "no null crime_id": clean.filter(F.col("crime_id").isNull()).count() == 0,
    "crime_id unique":  clean.count() == clean.select("crime_id").distinct().count(),
    "coords inside UK": clean.filter(~F.col("lat").between(49.8, 60.9) | ~F.col("lng").between(-8.7, 1.8)).count() == 0,
    "outcome filled":   clean.filter(F.col("outcome").isNull()).count() == 0,
}
print(checks)
assert all(checks.values()), "Data quality check failed"

clean.write.mode("overwrite").parquet(CURATED + "silver/crimes")   # overwrite = idempotent too
print(clean.count(), "rows written")
display(clean.limit(10))


# COMMAND ----------

from pyspark.sql import Window

silver = spark.read.parquet(CURATED + "silver/crimes")
GOLD = CURATED + "gold/"
rank = lambda col: F.dense_rank().over(Window.orderBy(col))   # 1, 2, 3... surrogate keys

dim_category = (silver.select("category").distinct()
    .withColumn("category_key", rank("category"))
    .withColumn("category_name", F.initcap(F.regexp_replace("category", "-", " "))))   # "anti-social-behaviour" -> "Anti Social Behaviour"

dim_outcome = silver.select("outcome").distinct().withColumn("outcome_key", rank("outcome"))

dim_month = (silver.select("month_start").distinct()
    .withColumn("month_key", F.year("month_start") * 100 + F.month("month_start"))   # 2026-10-01 -> 202610
    .withColumn("year", F.year("month_start"))
    .withColumn("month_name", F.date_format("month_start", "MMMM")))

dim_location = (silver.groupBy(F.col("street_id").alias("location_key"))
    .agg(F.first("street_name").alias("street_name"), F.first("city").alias("city"),
         F.first("lat").alias("lat"), F.first("lng").alias("lng")))

fact_crime = (silver
    .join(dim_category, "category").join(dim_outcome, "outcome")
    .withColumn("month_key", F.year("month_start") * 100 + F.month("month_start"))
    .select("crime_id", "persistent_id", "month_key", "category_key",
            F.col("street_id").alias("location_key"), "outcome_key", "lat", "lng"))

assert fact_crime.count() == silver.count(), "Rows lost in joins"   # DQ: joins must not drop crimes

for name, df in {"dim_category": dim_category, "dim_outcome": dim_outcome, "dim_month": dim_month,
                 "dim_location": dim_location, "fact_crime": fact_crime}.items():
    df.write.mode("overwrite").parquet(GOLD + name)
    print(f"{name}: {df.count()} rows")

# COMMAND ----------

# Denormalised documents for MongoDB: one self-contained JSON document per crime
docs = (spark.read.parquet(CURATED + "silver/crimes")
    .select(
        F.col("crime_id").alias("_id"),                       # Mongo's primary key
        "persistent_id", "city", "category", "outcome", "street_name",
        F.date_format("month_start", "yyyy-MM").alias("month"),
        F.date_format("outcome_month", "yyyy-MM").alias("outcome_month"),
        F.struct(F.lit("Point").alias("type"),                # GeoJSON point: Mongo's geo format
                 F.array("lng", "lat").alias("coordinates")).alias("location")))   # GeoJSON is [lng, lat]

docs.coalesce(1).write.mode("overwrite").json(CURATED + "export/crime_docs")   # coalesce(1) = one file
print(docs.count(), "documents")