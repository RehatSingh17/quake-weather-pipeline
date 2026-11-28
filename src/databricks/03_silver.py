# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Silver layer (clean, typed, deduplicated)
# MAGIC * Parses the raw JSON with an explicit schema (new/unknown fields are simply ignored - raw is kept in bronze).
# MAGIC * Validates records; bad ones go to `silver_rejected` instead of failing the job.
# MAGIC * **Deduplication:** `MERGE` on `event_id`; a row is only replaced when `updated_time` is newer
# MAGIC   (USGS revises events). Within one batch the newest revision is picked with a window function.

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import functions as F, Window
from pyspark.sql.types import *

CATALOG, SCHEMA = "workspace", "quake_weather"
T = lambda name: f"{CATALOG}.{SCHEMA}.{name}"

usgs_schema = StructType([StructField("features", ArrayType(StructType([
    StructField("id", StringType()),
    StructField("properties", StructType([
        StructField("mag", DoubleType()), StructField("place", StringType()),
        StructField("time", LongType()), StructField("updated", LongType()),
        StructField("url", StringType()), StructField("felt", IntegerType()),
        StructField("alert", StringType()), StructField("status", StringType()),
        StructField("tsunami", IntegerType()), StructField("sig", IntegerType()),
        StructField("net", StringType()), StructField("magType", StringType()),
        StructField("type", StringType()),
    ])),
    StructField("geometry", StructType([StructField("coordinates", ArrayType(DoubleType()))])),
])))])

weather_schema = StructType([
    StructField("event_id", StringType()),
    StructField("fetched_at", StringType()),
    StructField("response", StructType([
        StructField("elevation", DoubleType()),
        StructField("current", StructType([
            StructField("time", StringType()),
            StructField("temperature_2m", DoubleType()),
            StructField("relative_humidity_2m", DoubleType()),
            StructField("precipitation", DoubleType()),
            StructField("wind_speed_10m", DoubleType()),
            StructField("weather_code", IntegerType()),
        ])),
    ])),
])

def upsert(src, table, key, newer_col):
    """Insert new keys; update existing keys only when the incoming row is newer."""
    if not spark.catalog.tableExists(table):
        src.write.format("delta").saveAsTable(table)
        return
    (DeltaTable.forName(spark, table).alias("t")
        .merge(src.alias("s"), f"t.{key} = s.{key}")
        .whenMatchedUpdateAll(condition=f"s.{newer_col} > t.{newer_col}")
        .whenNotMatchedInsertAll()
        .execute())

# COMMAND ----------
# MAGIC %md ## Earthquakes

# COMMAND ----------

bronze = spark.table(T("bronze_usgs_raw"))
feat = (bronze.withColumn("j", F.from_json("raw_json", usgs_schema))
        .select("source_file", "ingested_at", F.explode("j.features").alias("f")))

flat = feat.select(
    F.col("f.id").alias("event_id"),
    F.col("f.properties.mag").alias("magnitude"),
    F.coalesce("f.properties.magType", F.lit("unknown")).alias("mag_type"),
    F.coalesce("f.properties.type", F.lit("earthquake")).alias("event_type"),
    F.coalesce("f.properties.net", F.lit("unknown")).alias("net_code"),
    F.col("f.properties.place").alias("place"),
    F.timestamp_millis("f.properties.time").alias("event_time"),
    F.timestamp_millis("f.properties.updated").alias("updated_time"),
    F.col("f.geometry.coordinates")[1].alias("latitude"),
    F.col("f.geometry.coordinates")[0].alias("longitude"),
    F.col("f.geometry.coordinates")[2].alias("depth_km"),
    F.col("f.properties.sig").alias("significance"),
    F.col("f.properties.tsunami").alias("tsunami"),
    F.col("f.properties.felt").alias("felt_reports"),
    F.col("f.properties.alert").alias("alert_level"),
    F.col("f.properties.status").alias("status"),
    F.col("f.properties.url").alias("url"),
    "source_file", "ingested_at",
)

has_comma = F.col("place").contains(", ")
flat = (flat
        .withColumn("region", F.when(has_comma, F.regexp_extract("place", r"^.*, ([^,]*)$", 1))
                               .otherwise(F.coalesce("place", F.lit("Unknown"))))
        .withColumn("place_detail", F.when(has_comma, F.regexp_extract("place", r"^(.*), [^,]*$", 1))))

valid_rule = F.coalesce(F.col("event_id").isNotNull() & F.col("event_time").isNotNull() & F.col("updated_time").isNotNull()
              & F.col("latitude").between(-90, 90) & F.col("longitude").between(-180, 180)
              & (F.col("magnitude").isNull() | F.col("magnitude").between(-2, 10)), F.lit(False))   # NULL => invalid

good, bad = flat.filter(valid_rule), flat.filter(~valid_rule)

# keep only the newest revision of each event inside this batch
w = Window.partitionBy("event_id").orderBy(F.col("updated_time").desc(), F.col("ingested_at").desc())
latest = good.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")

upsert(latest, T("silver_earthquake"), "event_id", "updated_time")

# silver is rebuilt from ALL of bronze each run, so the reject table is rebuilt too (no duplicates)
n_bad = bad.count()
(bad.select("event_id", "source_file", "ingested_at", F.lit("failed validation").alias("reason"))
    .write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(T("silver_rejected")))
print("silver_earthquake rows:", spark.table(T("silver_earthquake")).count(), "| rejected records:", n_bad)

# COMMAND ----------
# MAGIC %md ## Weather

# COMMAND ----------

wx = (spark.table(T("bronze_weather_raw"))
      .withColumn("j", F.from_json("raw_json", weather_schema))
      .select(
          F.col("j.event_id").alias("event_id"),
          F.to_timestamp("j.fetched_at").alias("fetched_at"),
          F.to_timestamp("j.response.current.time").alias("observed_time"),
          F.col("j.response.current.temperature_2m").alias("temperature_c"),
          F.col("j.response.current.relative_humidity_2m").alias("relative_humidity_pct"),
          F.col("j.response.current.precipitation").alias("precipitation_mm"),
          F.col("j.response.current.wind_speed_10m").alias("wind_speed_kmh"),
          F.col("j.response.current.weather_code").alias("weather_code"),
          F.col("j.response.elevation").alias("elevation_m"),
          "source_file", "ingested_at"))

wx_ok = wx.filter(F.col("event_id").isNotNull() & F.col("fetched_at").isNotNull()
                  & F.col("temperature_c").between(-90, 60))
w2 = Window.partitionBy("event_id").orderBy(F.col("fetched_at").desc())
wx_latest = wx_ok.withColumn("rn", F.row_number().over(w2)).filter("rn = 1").drop("rn")

upsert(wx_latest, T("silver_weather"), "event_id", "fetched_at")
print("silver_weather rows:", spark.table(T("silver_weather")).count())

# COMMAND ----------

display(spark.table(T("silver_earthquake")).orderBy(F.col("event_time").desc()).limit(20))
