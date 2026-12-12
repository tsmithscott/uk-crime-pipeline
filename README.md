# UK crime data pipeline (Azure, Databricks, MongoDB)

I built this project to get hands-on experience with the Azure data stack (Data Factory, Data Lake Gen2, Databricks and Azure SQL) and with MongoDB. It is a batch pipeline that takes 12 months of street-level crime data for four city centres from the public [data.police.uk](https://data.police.uk/docs/) API, stores it in a data lake, profiles and cleans it with PySpark, models it as a star schema, and loads it into Azure SQL and MongoDB.

As well as moving the data, I wanted to practise data profiling, data quality checks, testing and documentation. Everything runs on free tiers.

## Architecture

```mermaid
flowchart LR
    API["data.police.uk API"] -->|"ADF ingest"| RAW[("Bronze: raw JSON")]
    RAW -->|"PySpark clean + DQ checks"| SILVER[("Silver: cleaned Parquet")]
    SILVER -->|"PySpark star schema"| GOLD[("Gold: star schema Parquet")]
    GOLD -->|"ADF copy"| SQL[("Azure SQL Database")]
    SILVER -->|"PySpark GeoJSON export"| DOCS[("Export: JSON documents")]
    DOCS -->|"pymongo upsert"| MONGO[("MongoDB Atlas")]
```

| Stage | Tool | Where |
|---|---|---|
| Ingest | Azure Data Factory: `PL_Ingest_All` loops over the 4 cities and runs `PL_Ingest_City` for each one, which loops over the 12 months and copies each month's API response into the lake | `adf/pipeline/PL_Ingest_All.json`, `PL_Ingest_City.json` |
| Clean (silver) | Databricks notebook, PySpark | `notebooks/02_transform.py`, `src/transforms.py` |
| Model (gold) | PySpark star schema (4 dimensions, 1 fact) | `src/transforms.py` |
| Serve (relational) | ADF `PL_Load_SQL` clears the tables, then copies each gold table into Azure SQL (dimensions first, fact last); analytical T-SQL | `adf/pipeline/PL_Load_SQL.json`, `sql/` |
| Serve (document) | Databricks export, pymongo load, aggregation pipelines | `mongo/` |
| Test | pytest + local PySpark, GitHub Actions | `tests/`, `.github/workflows/` |
| Infrastructure | Azure CLI | `infra/setup.sh` |

Security: Data Factory and Databricks access the lake using **managed identities** with the Storage Blob Data Contributor role on the storage account only. Azure SQL uses Microsoft Entra authentication only (no SQL passwords). The MongoDB connection string lives in a gitignored `.env`.

## Data source and scope

- data.police.uk street-level crimes, Nov 2025 to Oct 2026, under the [Open Government Licence v3.0](https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/).
- The API can't filter by city. It returns crimes within **1 mile of a point**, so I used a point in the centre of each city (Manchester, Leeds, Liverpool and Sheffield). This means the figures are for **city centres**, not whole force areas.

## Lake layout (medallion)

```
raw/street_crime/city=leeds/month=2026-10/data.json     bronze: untouched API output
curated/silver/crimes/                                  silver: cleaned, typed, de-duplicated
curated/gold/{dim_category, dim_outcome, dim_month,     gold: star schema
              dim_location, fact_crime}/
curated/export/crime_docs/                              GeoJSON documents for MongoDB
```

I used Hive-style `key=value` folder names so that Spark reads `city` and `month` as columns and can skip folders it doesn't need.

## Data model

```mermaid
erDiagram
    dim_category ||--o{ fact_crime : "category_key"
    dim_outcome ||--o{ fact_crime : "outcome_key"
    dim_month ||--o{ fact_crime : "month_key"
    dim_location ||--o{ fact_crime : "location_key"
    fact_crime {
        BIGINT crime_id PK
        CHAR persistent_id
        INT month_key FK
        INT category_key FK
        BIGINT location_key FK
        INT outcome_key FK
        FLOAT lat
        FLOAT lng
    }
    dim_category {
        INT category_key PK
        NVARCHAR category
        NVARCHAR category_name
    }
    dim_outcome {
        INT outcome_key PK
        NVARCHAR outcome
    }
    dim_month {
        INT month_key PK
        DATE month_start
        INT year
        NVARCHAR month_name
    }
    dim_location {
        BIGINT location_key PK
        NVARCHAR street_name
        NVARCHAR city
        FLOAT lat
        FLOAT lng
    }
```

DDL with primary and foreign keys and indexes: [`sql/schema.sql`](sql/schema.sql).

## Profiling findings

Before writing any cleaning rules I profiled the raw data to see what problems it had. My full notes are in [`docs/profiling-findings.md`](docs/profiling-findings.md).

1. **Missing data for Manchester.** Manchester only had 0 to 11 records a month, compared with around 1,300 to 1,800 for the other cities, and September 2026 had none. I checked other towns in Greater Manchester and they also returned 0, so the gap is in the published data and not my coordinates. Because September was missing, a simple `GROUP BY` returned 47 city-months instead of 48, which caused a bug later (see below).
2. **Completeness.** The main fields are 100% filled in. `persistent_id`, `outcome` and `outcome_month` are missing on 10.6% of rows, and I found that **all 5,404 of those rows are anti-social behaviour**, which never has a crime outcome. `context` and `location_subtype` were 100% empty, so I dropped them.
3. **Duplicates.** There were none (50,897 rows and 50,897 unique IDs). I kept a de-duplication step anyway so that re-running the pipeline can't double count anything.
4. **Anonymised locations.** The top "streets" were labels like *On or near Shopping Area* or *Nightclub*. data.police.uk anonymises locations by moving each crime to a nearby map point, and lots of different points share the same label. Grouping by street name merged unrelated places together, so I grouped by the location ID instead.
5. **Outcomes change over time.** The API gives the latest outcome for each crime, so older months can change when the pipeline is re-run. Because of this the loads overwrite instead of appending, and outcome rates for recent months aren't final.
6. **Ingestion issue.** Data Factory's JSON output added a byte-order mark (BOM) by default, which broke Python's JSON parser. I fixed it by setting the encoding to "UTF-8 without BOM".

## Data quality

Cleaning rules in the silver layer:
- Coordinates converted from text to numbers, and months to dates.
- Blank `persistent_id` changed to null.
- Missing outcomes filled with "Not applicable (ASB)" for anti-social behaviour, and "Unknown" for anything else.
- Duplicates removed on `crime_id`.

The notebook **stops before writing any data** if one of these checks fails:

| Check | Result |
|---|---|
| No null `crime_id` | pass |
| `crime_id` unique | pass |
| Coordinates inside UK bounds | pass |
| Every row has an outcome | pass |
| Fact table row count = silver row count (no rows lost in joins) | pass |
| Azure SQL row counts = gold Parquet counts (`sql/queries.sql` Q0) | pass |
| MongoDB city totals = Azure SQL city totals | pass |

## What the data shows

From [`sql/queries.sql`](sql/queries.sql) and [`mongo/queries.py`](mongo/queries.py), all 50,897 crimes:

- **Violent crime is the top category in every city**, making up 28.5% of all crimes. Shoplifting is second overall, which makes sense as the sample covers city-centre shopping areas.
- Liverpool is the only city with **drugs** in its top three (3,443).
- Leeds, Liverpool and Sheffield all had a **spike in March 2026** compared with February.
- There were **2,896 crimes within 250 m of Leeds Corn Exchange** over the year (MongoDB `$geoNear` query using a 2dsphere index).

**A bug I found:** my first month-on-month query used `LAG` to compare each month with the one before. For Manchester it compared October with August, because September had no rows. The query didn't error, it just gave the wrong answer. I fixed it by building a full city × month grid (`CROSS JOIN`, then `LEFT JOIN` the counts) so that missing months show as 0.

## SQL vs MongoDB here

| | Azure SQL (star schema) | MongoDB (documents) |
|---|---|---|
| Shape | Fact table + dimension tables, enforced keys | One self-contained document per crime |
| Good at | Joins, aggregations, BI tools, integrity | Flexible fields, geospatial queries, fast reads of a whole record |
| Used for in this project | Monthly trends, outcome rates, reconciliation | `$geoNear` radius search; ASB documents simply omit fields they don't have |

## Testing

```
uv pip install -r requirements-dev.txt
pytest -q
```

The cleaning and modelling code is in `src/transforms.py` as functions, and the Databricks notebook imports them, so the code that is tested is the same code that runs.

There are 11 tests that use a small 5-row sample. I made the sample include the problems I found during profiling: a duplicate, a blank ID, an anti-social behaviour row and a crime with no outcome yet. The tests check that duplicates are removed, the outcome rules work, the quality checks catch bad data, no rows are lost in the star schema joins, and the GeoJSON coordinates are in `[lng, lat]` order. GitHub Actions runs the tests on every push.

## Run it yourself

1. `infra/setup.sh`: create the resource group, storage, Data Factory, SQL and Databricks (Azure free account).
2. In Data Factory, connect the repo (Manage → Git configuration, root folder `/adf`) and trigger `PL_Ingest_All`.
3. In Databricks, set up a Unity Catalog credential and external locations for `raw` and `curated`, then add this repo as a Databricks **Git folder** (so the notebook can import `src/`) and run `notebooks/02_transform.py`.
4. Run `sql/schema.sql` in the Azure SQL query editor, then trigger `PL_Load_SQL`.
5. Put `MONGO_URI` in `.env`, download the export, then `python mongo/load.py data/crime_docs.json` and `python mongo/queries.py`.

## Cost and teardown

I used free tiers throughout: Azure free account credit, the Azure SQL free offer (which pauses when it reaches its monthly limit), Databricks serverless compute (which shuts itself down), and MongoDB Atlas M0. All the Azure resources are in one resource group, so they can be deleted with one command:

```
az group delete -n rg-gmcrime --yes
```

## What I'd do next

- Run it on a schedule with an ADF trigger, and send alerts when a run or a quality check fails.
- Make the loads incremental so it only fetches new months, plus recent months whose outcomes might have changed.
- Use Delta Lake with `MERGE` instead of overwriting Parquet files.
- Store secrets in Key Vault, and use separate dev and prod environments with CI/CD.
- Cover whole force areas using polygon queries or the bulk downloads instead of 1-mile circles.

## Screenshots

| | |
|---|---|
| ADF ingest run | ![](docs/screenshots/adf-ingest-run.png) |
| Databricks DQ checks | ![](docs/screenshots/databricks-dq-checks.png) |
| ADF load to SQL | ![](docs/screenshots/adf-load-sql.png) |
| SQL tables and reconciliation | ![](docs/screenshots/sql-tables.png) |