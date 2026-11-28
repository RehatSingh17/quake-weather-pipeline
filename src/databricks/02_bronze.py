# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Bronze layer (raw, append-only Delta)
# MAGIC Each landing file is stored **as-is** (the full JSON text) with lineage columns.
# MAGIC Incremental: files already present in bronze (`source_file`) are skipped.

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG, SCHEMA, VOLUME = "workspace", "quake_weather", "landing"
LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
T = lambda name: f"{CATALOG}.{SCHEMA}.{name}"

# COMMAND ----------

def load_bronze(folder: str, pattern: str, table: str) -> None:
    raw = (spark.read.format("text").option("wholetext", True)
           .option("pathGlobFilter", pattern)
           .load(f"{LANDING}/{folder}")
           .select(F.col("value").alias("raw_json"),
                   F.col("_metadata.file_path").alias("source_file"),
                   F.col("_metadata.file_modification_time").alias("file_modified_at"))
           .withColumn("ingested_at", F.current_timestamp()))

    if spark.catalog.tableExists(table):
        known = spark.table(table).select("source_file").distinct()
        raw = raw.join(known, "source_file", "left_anti")      # only new files

    n = raw.count()
    if n:
        raw.write.format("delta").mode("append").saveAsTable(table)
    print(f"{table}: appended {n} new file(s); total rows = {spark.table(table).count() if spark.catalog.tableExists(table) else 0}")

load_bronze("usgs", "*.geojson", T("bronze_usgs_raw"))
load_bronze("weather", "*.json", T("bronze_weather_raw"))

# COMMAND ----------

display(spark.table(T("bronze_usgs_raw")).select("source_file", "ingested_at", F.length("raw_json").alias("bytes")))
