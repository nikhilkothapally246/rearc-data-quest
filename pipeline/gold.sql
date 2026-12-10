-- PRIMARY implementation (Spark SQL). PySpark alternatives: gold_alt_pyspark.py
-- ${catalog}, ${silver_schema}, ${gold_schema} come from pipeline configuration.

-- Q1: mean and standard deviation of annual US population, 2013-2018 inclusive.
-- Sample stddev is the primary figure; population stddev is shown alongside (ambiguity noted in PROCESS.md).
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.${gold_schema}.gold_population_stats
COMMENT 'Q1: mean/stddev of US population 2013-2018'
AS
SELECT
  MIN(year)                          AS start_year,
  MAX(year)                          AS end_year,
  COUNT(*)                           AS n_years,
  ROUND(AVG(population), 2)          AS mean_population,
  ROUND(STDDEV_SAMP(population), 2)  AS stddev_population_sample,
  ROUND(STDDEV_POP(population), 2)   AS stddev_population_pop
FROM ${catalog}.${silver_schema}.silver_population
WHERE year BETWEEN 2013 AND 2018;

-- Q2: best year per series = year with the largest sum of value across Q01-Q04.
-- Ties resolve to the most recent year. n_quarters exposes incomplete years (e.g. current year).
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.${gold_schema}.gold_best_year_per_series
COMMENT 'Q2: best year per BLS series with readable label'
AS
WITH yearly AS (
  SELECT series_id, year, SUM(value) AS total_value, COUNT(*) AS n_quarters
  FROM ${catalog}.${silver_schema}.silver_bls_data
  WHERE is_quarter
  GROUP BY series_id, year
),
ranked AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY series_id ORDER BY total_value DESC, year DESC) AS rn
  FROM yearly
)
SELECT
  r.series_id,
  s.series_title AS series_label,
  r.year         AS best_year,
  r.total_value  AS best_year_value,
  r.n_quarters
FROM ranked r
LEFT JOIN ${catalog}.${silver_schema}.silver_bls_series s ON r.series_id = s.series_id
WHERE r.rn = 1;

-- Q3: PRS30006032 / Q01 value by year, with population where available.
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.${gold_schema}.gold_series_q01_with_population
COMMENT 'Q3: PRS30006032 Q01 by year joined to population'
AS
SELECT d.series_id, d.year, d.period, d.value, p.population
FROM ${catalog}.${silver_schema}.silver_bls_data d
LEFT JOIN ${catalog}.${silver_schema}.silver_population p ON d.year = p.year
WHERE d.series_id = 'PRS30006032' AND d.period = 'Q01';
