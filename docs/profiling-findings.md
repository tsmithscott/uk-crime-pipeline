# Profiling findings (for README)

Dataset: data.police.uk street-level crime, 1-mile radius of 4 city centres, Nov 2025–Oct 2026.

1. **Coverage gap:** Manchester (GMP area) returns ~0–11 records/month vs ~1,300–1,800 for Leeds/Liverpool; 2026-09 has zero, so a naive GROUP BY returns 47 city-months not 48. Confirmed force-wide (Bolton, Salford, Stockport = 0 for 2026-10) and point verified inside greater-manchester via locate-neighbourhood API. Fix: build a complete city × month grid and flag low-volume months.
2. **Completeness (% null or blank):**
   - 0%: crime_id, city, month, category, lat, lng, street_id, street_name, location_type
   - 10.6%: persistent_id, outcome, outcome_month (same 5,404 rows: all anti-social-behaviour, which has no crime outcome or persistent ID; confirmed)
   - 100%: location_subtype, context → dropped from curated model
3. **Duplicates:** none. 50,897 rows = 50,897 distinct crime_id; 45,493 non-blank persistent_id all distinct. Dedupe kept as a defensive step.
4. **Manchester location_type:** all 58 records are 'Force' (not BTP), so a small number of GMP records do exist; volume is the issue, not source.
5. **Ingestion gotchas:** ADF JSON sink wrote UTF-8 BOM by default (set to "UTF-8 without BOM"); API has no city filter (centre point + 1-mile radius).
6. **Outcomes change over time:** the API returns each crime's *latest* outcome, so `outcome_month` can be later than the crime month (e.g. Hartley Quay, Liverpool: crime Nov 2025, outcome "Unable to prosecute suspect" Feb 2026). Re-running the pipeline can update historical months, so loads overwrite rather than append (idempotent), and older months are not "final".

## Cleaning rules applied (silver)
- Dropped `context`, `location_subtype` (100% empty)
- lat/lng cast text → double; month and outcome month → first-of-month dates
- Blank `persistent_id` → null
- ASB outcome → "Not applicable (ASB)"; any other missing outcome → "Unknown"
- Dedupe on `crime_id` (none found, kept for idempotency / overlapping radii)
- DQ asserts: no null crime_id, crime_id unique, coords inside UK bounds, outcome filled (all passed, 50,897 rows)

## Query findings
- **Gap bug caught:** month-on-month LAG query compared Manchester Oct 2026 with Aug 2026 because Sep had no rows. Fixed with a city × month grid (CROSS JOIN + LEFT JOIN, COUNT(column)). Same root cause as finding 1.
- **March 2026 spike** in Leeds (+256), Liverpool (+431), Sheffield (+53) vs Feb.
- **% closed "no suspect identified"** (Q2, incl. ASB in denominator): Leeds 42.7%, Sheffield 33.8%, Liverpool 27.4%, Manchester 6.9% (n=58, too small to compare). Caveats: ASB rows have no outcome so they dilute the %, and recent months are still "under investigation" (outcomes are latest-known), so rates aren't final.
- **Top categories** (Q1, all cities): Violent Crime 14,506 (28.5%), Shoplifting 7,798, Anti Social Behaviour 5,404, Drugs 4,843, Public Order 4,326. Shoplifting ranks high because the sample is city-centre retail areas (1-mile radius), so this isn't representative of whole force areas.
- **"Streets" are anonymised snap points** (Q3): top "streets" are generic labels ("On or near Shopping Area" Leeds 1,624; "Nightclub" Liverpool 1,507; "Parking Area", "Supermarket"). data.police.uk anonymises locations to nearby map points named by type, and grouping by street_name merges many distinct points sharing a label. Fix: group by location_key (the point), not name. Duncan Street (Leeds, 886) is the top real street name.
- **Top category per city** (Q4, ROW_NUMBER): Violent Crime in all four (Leeds 4,928; Liverpool 5,252; Sheffield 4,286; Manchester 40 of 58 = 69%, small n).
- **Totals by city** (12 months): Liverpool 18,620; Leeds 17,884; Sheffield 14,335; Manchester 58. All cities: 50,897.
- **Star schema / reconciliation** (Q0): fact_crime 50,897; dim_location 1,692; dim_category 14; dim_outcome 16; dim_month 12. SQL counts match curated/gold exactly; fact count = silver count (no rows lost in joins).

## MongoDB results
- Loaded 50,897 documents into `uk_crime.crimes` via idempotent upserts; indexes `location_2dsphere` and `city_1_month_1_category_1`.
- **Cross-store reconciliation:** per-city totals in MongoDB match Azure SQL exactly (Liverpool 18,620; Leeds 17,884; Sheffield 14,335; Manchester 58).
- **Top 3 per city:** Leeds violent 4,928 / shoplifting 3,479 / other theft 1,496; Liverpool violent 5,252 / **drugs 3,443** / shoplifting 2,246; Sheffield violent 4,286 / ASB 2,281 / shoplifting 2,073. Liverpool is the only city with drugs in its top 3.
- **Geo query ($geoNear):** 2,896 crimes within 250 m of Leeds Corn Exchange over 12 months (~16% of the Leeds sample); violent crime 993, shoplifting 413, drugs 285.
- **Flexible schema:** 5,404 documents have no `persistent_id` field, all anti-social-behaviour (matches the SQL finding).
- **Index use:** `explain()` on a city + month filter shows IXSCAN on the compound index (no collection scan).
