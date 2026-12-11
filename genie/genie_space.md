# Genie space: BLS Productivity

## Setup
- Title: BLS Productivity and US Population
- Description: Answers questions about US labor productivity series (BLS) and US population. Built on the Gold layer.
- Tables (add only these): `rearc.gold.gold_best_year_per_series`, `rearc.gold.gold_series_q01_with_population`, `rearc.gold.gold_population_stats`
- Do not add Bronze or Silver tables or the `*_pyspark` tables.

## General instructions (paste into the space)
- Data comes from the BLS Productivity and Costs program (`pr` series) and DataUSA US population.
- Each `series_id` is one measure for one sector, described by `series_label` (for example "Hours worked for the Manufacturing sector, % Change from previous quarter"). Always show `series_label` next to `series_id`.
- "Best year" means the year with the largest sum of values across the four quarters Q01 to Q04. The annual average period Q05 is not a quarter and is never included in that sum.
- `n_quarters` below 4 means the year is incomplete (usually the current year). Mention this when a best year has fewer than 4 quarters.
- Summing values is only meaningful within one series. Never add values from different series together.
- Values are in the series' own unit, which is in `series_label` (percent, index, hours, dollars).
- Population is the annual US population from the American Community Survey. Years without a population value show NULL.
- Standard deviation: report the sample standard deviation (`stddev_population_sample`) unless asked for the population version.

## Example questions with SQL (add as example SQL queries)

1. What is the best year for each series?
```sql
SELECT series_id, series_label, best_year, best_year_value
FROM rearc.gold.gold_best_year_per_series
ORDER BY series_id
```

2. How many series peaked in each year?
```sql
SELECT best_year, COUNT(*) AS series_count
FROM rearc.gold.gold_best_year_per_series
GROUP BY best_year
ORDER BY best_year
```

3. Which Manufacturing series peaked after 2020?
```sql
SELECT series_id, series_label, best_year
FROM rearc.gold.gold_best_year_per_series
WHERE series_label LIKE '%Manufacturing%' AND best_year > 2020
ORDER BY best_year DESC
```

4. What are the mean and standard deviation of US population from 2013 to 2018?
```sql
SELECT mean_population, stddev_population_sample, stddev_population_pop
FROM rearc.gold.gold_population_stats
```

5. Show the quarterly hours-worked change (PRS30006032, Q01) by year with population.
```sql
SELECT year, value, population
FROM rearc.gold.gold_series_q01_with_population
ORDER BY year
```

## Questions to test with (check each answer against the Gold tables)
- Which year was best for the most series?
- Which series have an incomplete best year?
- What was the population in the years where PRS30006032 Q01 had a value?
- What is the best year for labor productivity series?
