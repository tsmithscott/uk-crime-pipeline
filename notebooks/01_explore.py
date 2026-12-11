# Databricks notebook source
# Load raw data from ADLS, print the data schema, print the count of records for each city grouped by month
raw = (spark.read
       .option("multiLine", True)   # each file is one JSON array, not one object per line
       .json("abfss://raw@stgmcrime12729.dfs.core.windows.net/street_crime/"))
raw.printSchema()
display(raw.groupBy("city",
                    "month").count().orderBy("city", "month"))


# COMMAND ----------

# Import pyspark functions, gather the counts as above, and create separate dataframes for cities and months
from pyspark.sql import functions as F
counts = raw.groupBy("city", "month").count()
cities = raw.select("city").distinct()
months = raw.select("month").distinct()
grid = cities.crossJoin(months) # cross-join data frames to get every month combined with every city (4x12=48)
full = (grid.join(counts, on=["city","month"], how="left")).fillna(0, subset=["count"]).orderBy("city","month") # left join and fill null count values with 0
display(full) # display the output

# COMMAND ----------

# Flatten: one column per value, nested fields pulled out with dotted paths
flat = raw.select(
    F.col("id").alias("crime_id"),
    "persistent_id", "city", "month", "category",
    F.col("location.latitude").alias("lat"),
    F.col("location.longitude").alias("lng"),
    F.col("location.street.id").alias("street_id"),
    F.col("location.street.name").alias("street_name"),
    "location_type", "location_subtype", "context",
    F.col("outcome_status.category").alias("outcome"),
    F.col("outcome_status.date").alias("outcome_month"),
)

# Find which percentage of each column is blank
def calc_pct_missing(c):
    s = F.trim(F.col(c).cast("string"))
    return F.round(100 * F.avg(F.when(s.isNull() | (s == ""), 1).otherwise(0)), 1).alias(c)

display(flat.select([calc_pct_missing(c) for c in flat.columns]))

# COMMAND ----------

# Identify and output duplicates
total = flat.count()
print("rows:", total)
print("distinct crime_id:", flat.select("crime_id").distinct().count())
print("distinct persistent_id (non-blank):",
      flat.filter(F.col("persistent_id") != "").select("persistent_id").distinct().count(),
      "of", flat.filter(F.col("persistent_id") != "").count())

# COMMAND ----------

# Identifying who recorded the few manchester crimes
display(flat.filter(F.col("city") == "manchester").groupBy("location_type").count())

# COMMAND ----------

# Identifying which crimes never get a persistent_id
display(flat.filter(F.col("persistent_id") == "").groupBy("category").count().orderBy(F.desc("count")))