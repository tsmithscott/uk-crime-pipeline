# Databricks notebook source
import os, sys
sys.path.insert(0, os.path.abspath(".."))   # repo root, when this notebook runs from a Databricks Git folder

from pyspark.sql import functions as F
from src.transforms import build_star, clean_crimes, quality_checks, to_documents

RAW = "abfss://raw@stgmcrime12729.dfs.core.windows.net/street_crime/"
CURATED = "abfss://curated@stgmcrime12729.dfs.core.windows.net/"
GOLD = CURATED + "gold/"

# Bronze -> silver (logic and unit tests live in src/transforms.py and tests/)
raw = spark.read.option("multiLine", True).json(RAW)
clean = clean_crimes(raw)

# Data quality checks: stop the pipeline rather than load bad data
checks = quality_checks(clean)
print(checks)
assert all(checks.values()), "Data quality check failed"

clean.write.mode("overwrite").parquet(CURATED + "silver/crimes")   # overwrite = idempotent
print(clean.count(), "rows written")

# COMMAND ----------

# Silver -> gold star schema
silver = spark.read.parquet(CURATED + "silver/crimes")
star = build_star(silver)
assert star["fact_crime"].count() == silver.count(), "Rows lost in joins"

for name, df in star.items():
    df.write.mode("overwrite").parquet(GOLD + name)
    print(f"{name}: {df.count()} rows")

# COMMAND ----------

# Denormalised documents for MongoDB: one self-contained JSON document per crime
docs = to_documents(spark.read.parquet(CURATED + "silver/crimes"))

docs.coalesce(1).write.mode("overwrite").json(CURATED + "export/crime_docs")   # coalesce(1) = one file
print(docs.count(), "documents")