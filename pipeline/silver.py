from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("catalog")
BRONZE = f"{CATALOG}.{spark.conf.get('bronze_schema')}"
SILVER = f"{CATALOG}.{spark.conf.get('silver_schema')}"


@dp.materialized_view(name=f"{SILVER}.silver_bls_data",
                      comment="Typed, trimmed, de-duplicated BLS observations")
@dp.expect_all_or_drop({
    "value_is_numeric": "value IS NOT NULL",       # try_cast turns '-' / blanks into NULL
    "year_valid": "year BETWEEN 1900 AND 2100",
    "period_valid": "period RLIKE '^(Q0[1-5]|M(0[1-9]|1[0-3])|S0[1-3])$'",
})
def silver_bls_data():
    b = spark.read.table(f"{BRONZE}.bronze_bls_data")
    return (b.select(
                F.trim("series_id").alias("series_id"),
                F.expr("try_cast(trim(year) AS INT)").alias("year"),
                F.trim("period").alias("period"),
                F.expr("try_cast(trim(value) AS DOUBLE)").alias("value"),
                F.trim("footnote_codes").alias("footnote_codes"))
            .dropDuplicates(["series_id", "year", "period"])
            # Q01-Q04 are quarters; Q05 is the annual average and must not be summed with them
            .withColumn("is_quarter", F.col("period").rlike("^Q0[1-4]$")))


@dp.materialized_view(name=f"{SILVER}.silver_bls_series", comment="Series dimension, trimmed and typed")
@dp.expect_all_or_drop({"series_id_not_null": "series_id IS NOT NULL"})
def silver_bls_series():
    b = spark.read.table(f"{BRONZE}.bronze_bls_series")
    cols = [F.trim(F.col(c)).alias(c) for c in b.columns if not c.startswith("_")]
    return (b.select(*cols)
            .withColumn("begin_year", F.expr("try_cast(begin_year AS INT)"))
            .withColumn("end_year", F.expr("try_cast(end_year AS INT)"))
            .dropDuplicates(["series_id"]))


@dp.materialized_view(name=f"{SILVER}.silver_population", comment="US population by year")
@dp.expect_all_or_drop({
    "year_not_null": "year IS NOT NULL",
    "population_positive": "population > 0",
})
def silver_population():
    b = spark.read.table(f"{BRONZE}.bronze_population")
    return (b.select(
                "nation_id", "nation",
                F.col("year").cast("int").alias("year"),
                F.col("population").cast("bigint").alias("population"))
            .dropDuplicates(["nation_id", "year"]))
