-- Analytical queries over the star schema (Azure SQL / T-SQL)

-- Q0. Reconciliation. Number of rows in each table
SELECT 'fact_crime' AS t, COUNT(*) AS n FROM dbo.fact_crime
UNION ALL SELECT 'dim_location', COUNT(*) FROM dbo.dim_location
UNION ALL SELECT 'dim_month', COUNT(*) FROM dbo.dim_month
UNION ALL SELECT 'dim_category', COUNT(*) FROM dbo.dim_category
UNION ALL SELECT 'dim_outcome', COUNT(*) FROM dbo.dim_outcome;

-- Q1. Top 5 Crime Categories Overall
SELECT TOP 5
        c.category_name,
        COUNT(*) AS crimes
FROM dbo.fact_crime f
JOIN dbo.dim_category c ON c.category_key = f.category_key
GROUP BY c.category_name
ORDER BY crimes DESC;

-- Q2. For each city, % of crimes with outcome "Investigation complete; no suspect identified"
SELECT l.city,
       COUNT(*) AS crimes,
       CAST(SUM(CASE WHEN o.outcome = 'Investigation complete; no suspect identified' THEN 1 ELSE 0 END) * 100.0
            / COUNT(*) AS DECIMAL(5,1)) AS pct_no_suspect
FROM dbo.fact_crime f
JOIN dbo.dim_location l ON l.location_key = f.location_key
JOIN dbo.dim_outcome  o ON o.outcome_key  = f.outcome_key
GROUP BY l.city
ORDER BY pct_no_suspect DESC;

-- Q3. Top 10 streets by number of crimes
-- Grouped by location_key too: street_name is often an anonymised label ("On or near Shopping Area")
-- shared by many different points, so grouping by name alone merges them.
SELECT TOP 10
       l.street_name,
       l.city,
       l.location_key,
       COUNT(*) AS crimes
FROM dbo.fact_crime f
JOIN dbo.dim_location l ON l.location_key = f.location_key
GROUP BY l.street_name, l.city, l.location_key
ORDER BY crimes DESC;

-- Q4. Most common category in each city (window function: rank within each city, keep #1)
WITH city_category AS (
    SELECT l.city,
           c.category_name,
           COUNT(*) AS crimes,
           ROW_NUMBER() OVER (PARTITION BY l.city ORDER BY COUNT(*) DESC) AS rn
    FROM dbo.fact_crime f
    JOIN dbo.dim_location l ON l.location_key = f.location_key
    JOIN dbo.dim_category c ON c.category_key = f.category_key
    GROUP BY l.city, c.category_name
)
SELECT city, category_name, crimes
FROM city_category
WHERE rn = 1
ORDER BY city;

-- Q5. Month-on-month change per city (LAG window function)
-- Uses a complete city x month grid so a month with zero crimes is 0, not missing.
-- Without it, LAG silently compares Manchester Oct 2026 with Aug 2026 (Sep has no rows).
WITH cities AS (SELECT DISTINCT city FROM dbo.dim_location),
grid AS (
    SELECT c.city, m.month_key, m.month_start
    FROM cities c CROSS JOIN dbo.dim_month m
),
monthly AS (
    SELECT g.city, g.month_start, COUNT(f.crime_id) AS crimes   -- COUNT(column) ignores NULLs, so empty months = 0
    FROM grid g
    LEFT JOIN dbo.dim_location l ON l.city = g.city
    LEFT JOIN dbo.fact_crime  f ON f.location_key = l.location_key AND f.month_key = g.month_key
    GROUP BY g.city, g.month_start
)
SELECT city, month_start, crimes,
       crimes - LAG(crimes) OVER (PARTITION BY city ORDER BY month_start) AS change_vs_prev_month
FROM monthly
ORDER BY city, month_start;
