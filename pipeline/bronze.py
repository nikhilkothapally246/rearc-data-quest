import re

from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Pipeline configuration: set `raw_volume_path` in the pipeline settings, e.g.
#   raw_volume_path = /Volumes/main/default/rearc_raw
RAW = spark.conf.get("raw_volume_path")
BRONZE = f"{spark.conf.get('catalog')}.{spark.conf.get('bronze_schema')}"
BLS = f"{RAW}/bls/pr"


def _clean_cols(df):
    """BLS headers carry trailing whitespace; normalise names only. Values stay raw strings.
    Capture file metadata BEFORE toDF(), which can drop the hidden _metadata column."""
    df = df.select("*", F.col("_metadata.file_path").alias("_source_file"))
    return (df.toDF(*[c.strip().lower() for c in df.columns])
            .withColumn("_ingested_at", F.current_timestamp()))


def _read_bls(pattern):
    df = (spark.read
          .option("sep", "\t")
          .option("header", True)
          .option("inferSchema", False)       # Bronze = raw; typing happens in Silver
          .csv(f"{BLS}/{pattern}"))
    return _clean_cols(df)


# --- Time series data (full history; superset of pr.data.0.Current) ---
@dp.materialized_view(name=f"{BRONZE}.bronze_bls_data", comment="Raw BLS pr.data.1.AllData, all columns as strings")
@dp.expect_all_or_drop({
    "series_id_not_null": "series_id IS NOT NULL",
    "year_not_null": "year IS NOT NULL",
    "period_not_null": "period IS NOT NULL",
})
@dp.expect_all({"has_value": "value IS NOT NULL"})   # warn only; Silver decides what to do
def bronze_bls_data():
    df = (spark.read.option("sep", "\t").option("header", True)
          .csv(f"{BLS}/pr.data.1.AllData"))
    return _clean_cols(df)


# --- Series dimension ---
@dp.materialized_view(name=f"{BRONZE}.bronze_bls_series", comment="Raw BLS pr.series")
@dp.expect_all_or_drop({"series_id_not_null": "series_id IS NOT NULL"})
def bronze_bls_series():
    return _read_bls("pr.series")


# --- Lookup tables (measure, sector, class, duration, period, ...) ---
# Dynamic: defined from a name map so new lookups are one line, not a new function.
LOOKUPS = {
    "bronze_bls_measure": "pr.measure",
    "bronze_bls_sector": "pr.sector",
    "bronze_bls_class": "pr.class",
    "bronze_bls_duration": "pr.duration",
    "bronze_bls_period": "pr.period",
    "bronze_bls_seasonal": "pr.seasonal",
    "bronze_bls_footnote": "pr.footnote",
}


def _make_lookup(table, fname):
    @dp.materialized_view(name=f"{BRONZE}.{table}", comment=f"Raw BLS {fname}")
    def _t():
        return _read_bls(fname)
    return _t


for _table, _file in LOOKUPS.items():
    _make_lookup(_table, _file)


# --- Population (DataUSA tesseract jsonrecords: {"data": [...], "source": [...]}) ---
@dp.materialized_view(name=f"{BRONZE}.bronze_population", comment="Raw DataUSA population records")
@dp.expect_all_or_drop({
    "year_not_null": "year IS NOT NULL",
    "population_not_null": "population IS NOT NULL",
})
def bronze_population():
    raw = (spark.read.option("multiLine", True).json(f"{RAW}/population/population.json"))
    df = raw.select(F.explode("data").alias("r")).select("r.*")
    # "Nation ID" etc. contain spaces, which Delta rejects: snake_case all names
    df = df.toDF(*[re.sub(r"[^0-9a-z]+", "_", c.strip().lower()).strip("_") for c in df.columns])
    return (df
            .withColumn("_source_file", F.lit(f"{RAW}/population/population.json"))
            .withColumn("_ingested_at", F.current_timestamp()))
