"""ALTERNATIVE implementations (PySpark DataFrame API) of the three Gold questions.
Primary versions are in gold.sql. These write *_pyspark tables so the two can be diffed:
  SELECT * FROM gold_best_year_per_series EXCEPT SELECT * FROM gold_best_year_per_series_pyspark
"""
from pyspark import pipelines as dp
from pyspark.sql import Window, functions as F

CATALOG = spark.conf.get("catalog")
SILVER = f"{CATALOG}.{spark.conf.get('silver_schema')}"
GOLD = f"{CATALOG}.{spark.conf.get('gold_schema')}"


@dp.materialized_view(name=f"{GOLD}.gold_population_stats_pyspark", comment="Q1 (PySpark alternative)")
def gold_population_stats_pyspark():
    return (spark.read.table(f"{SILVER}.silver_population")
            .where(F.col("year").between(2013, 2018))
            .agg(F.min("year").alias("start_year"),
                 F.max("year").alias("end_year"),
                 F.count("*").alias("n_years"),
                 F.round(F.avg("population"), 2).alias("mean_population"),
                 F.round(F.stddev_samp("population"), 2).alias("stddev_population_sample"),
                 F.round(F.stddev_pop("population"), 2).alias("stddev_population_pop")))


@dp.materialized_view(name=f"{GOLD}.gold_best_year_per_series_pyspark", comment="Q2 (PySpark alternative)")
def gold_best_year_per_series_pyspark():
    yearly = (spark.read.table(f"{SILVER}.silver_bls_data")
              .where("is_quarter")
              .groupBy("series_id", "year")
              .agg(F.sum("value").alias("total_value"), F.count("*").alias("n_quarters")))
    w = Window.partitionBy("series_id").orderBy(F.col("total_value").desc(), F.col("year").desc())
    series = spark.read.table(f"{SILVER}.silver_bls_series").select("series_id", "series_title")
    return (yearly.withColumn("rn", F.row_number().over(w))
            .where("rn = 1")
            .join(series, "series_id", "left")
            .select("series_id",
                    F.col("series_title").alias("series_label"),
                    F.col("year").alias("best_year"),
                    F.col("total_value").alias("best_year_value"),
                    "n_quarters"))


@dp.materialized_view(name=f"{GOLD}.gold_series_q01_with_population_pyspark", comment="Q3 (PySpark alternative)")
def gold_series_q01_with_population_pyspark():
    d = (spark.read.table(f"{SILVER}.silver_bls_data")
         .where((F.col("series_id") == "PRS30006032") & (F.col("period") == "Q01")))
    p = spark.read.table(f"{SILVER}.silver_population").select("year", "population")
    return d.join(p, "year", "left").select("series_id", "year", "period", "value", "population")
