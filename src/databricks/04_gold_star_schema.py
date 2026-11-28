# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Gold layer: star schema
# MAGIC `fact_earthquake` (grain: one row per earthquake, latest revision, with weather at the epicentre) plus
# MAGIC `dim_date`, `dim_time_of_day`, `dim_region`, `dim_magnitude_class`, `dim_weather_condition`.
# MAGIC Full refresh from silver on every run, so it is idempotent.

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG, SCHEMA = "workspace", "quake_weather"
T = lambda name: f"{CATALOG}.{SCHEMA}.{name}"

def save(df, name):
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(T(name)))
    print(f"{name}: {spark.table(T(name)).count()} rows")

eq = spark.table(T("silver_earthquake"))
wx = spark.table(T("silver_weather"))

# COMMAND ----------
# MAGIC %md ## Dimensions

# COMMAND ----------

dim_date = (eq.select(F.to_date("event_time").alias("full_date")).distinct()
    .select(
        F.date_format("full_date", "yyyyMMdd").cast("int").alias("date_key"),
        "full_date",
        F.year("full_date").alias("year"),
        F.quarter("full_date").alias("quarter"),
        F.month("full_date").alias("month"),
        F.date_format("full_date", "MMM").alias("month_name"),
        F.dayofmonth("full_date").alias("day"),
        F.dayofweek("full_date").alias("day_of_week"),          # 1 = Sunday
        F.date_format("full_date", "EEE").alias("day_name"),
        F.dayofweek("full_date").isin(1, 7).cast("int").alias("is_weekend")))
save(dim_date, "dim_date")

dim_time = (spark.range(24).select(
    F.col("id").cast("int").alias("time_key"), F.col("id").cast("int").alias("hour"),
    F.when(F.col("id").between(5, 11), "Morning").when(F.col("id").between(12, 16), "Afternoon")
     .when(F.col("id").between(17, 20), "Evening").otherwise("Night").alias("day_part")))
save(dim_time, "dim_time_of_day")

regions = eq.select(F.col("region").alias("region_name")).distinct().unionByName(
    spark.createDataFrame([("Unknown",)], ["region_name"])).distinct()
dim_region = regions.select(F.abs(F.xxhash64("region_name")).alias("region_key"), "region_name")
save(dim_region, "dim_region")

mag_classes = [(0, "Unknown", -1000.0, -999.0),
               (1, "Micro (<3)", -1000.0, 3.0), (2, "Minor (3-3.9)", 3.0, 4.0), (3, "Light (4-4.9)", 4.0, 5.0),
               (4, "Moderate (5-5.9)", 5.0, 6.0), (5, "Strong (6-6.9)", 6.0, 7.0),
               (6, "Major (7-7.9)", 7.0, 8.0), (7, "Great (8+)", 8.0, 1000.0)]
dim_mag = spark.createDataFrame(mag_classes, "mag_class_key int, class_name string, min_magnitude double, max_magnitude double")
save(dim_mag, "dim_magnitude_class")

wmo = [(0, "Clear sky", "Clear"), (1, "Mainly clear", "Clear"), (2, "Partly cloudy", "Cloudy"), (3, "Overcast", "Cloudy"),
       (45, "Fog", "Fog"), (48, "Depositing rime fog", "Fog"),
       (51, "Light drizzle", "Drizzle"), (53, "Moderate drizzle", "Drizzle"), (55, "Dense drizzle", "Drizzle"),
       (56, "Light freezing drizzle", "Drizzle"), (57, "Dense freezing drizzle", "Drizzle"),
       (61, "Slight rain", "Rain"), (63, "Moderate rain", "Rain"), (65, "Heavy rain", "Rain"),
       (66, "Light freezing rain", "Rain"), (67, "Heavy freezing rain", "Rain"),
       (71, "Slight snow fall", "Snow"), (73, "Moderate snow fall", "Snow"), (75, "Heavy snow fall", "Snow"), (77, "Snow grains", "Snow"),
       (80, "Slight rain showers", "Showers"), (81, "Moderate rain showers", "Showers"), (82, "Violent rain showers", "Showers"),
       (85, "Slight snow showers", "Showers"), (86, "Heavy snow showers", "Showers"),
       (95, "Thunderstorm", "Thunderstorm"), (96, "Thunderstorm with slight hail", "Thunderstorm"),
       (99, "Thunderstorm with heavy hail", "Thunderstorm"), (-1, "Unknown", "Unknown")]
dim_wx = spark.createDataFrame(wmo, "weather_condition_key int, description string, category string")
save(dim_wx, "dim_weather_condition")

# COMMAND ----------
# MAGIC %md ## Fact

# COMMAND ----------

dr, dm, dw = (spark.table(T(n)) for n in ("dim_region", "dim_magnitude_class", "dim_weather_condition"))
dm_real = dm.filter("mag_class_key > 0")

fact = (eq.alias("e")
    .join(wx.alias("w"), "event_id", "left")
    .join(dr.alias("r"), F.coalesce(F.col("e.region"), F.lit("Unknown")) == F.col("r.region_name"), "left")
    .join(dm_real.alias("m"), (F.col("e.magnitude") >= F.col("m.min_magnitude")) & (F.col("e.magnitude") < F.col("m.max_magnitude")), "left")
    .join(dw.select("weather_condition_key").alias("c"), F.col("w.weather_code") == F.col("c.weather_condition_key"), "left")
    .select(
        F.col("e.event_id").alias("event_id"),
        F.date_format("e.event_time", "yyyyMMdd").cast("int").alias("date_key"),
        F.hour("e.event_time").alias("time_key"),
        F.col("r.region_key").alias("region_key"),
        F.coalesce(F.col("m.mag_class_key"), F.lit(0)).alias("mag_class_key"),
        F.coalesce(F.col("c.weather_condition_key"), F.lit(-1)).alias("weather_condition_key"),
        F.col("e.magnitude").alias("magnitude"),
        F.col("e.depth_km").alias("depth_km"),
        F.col("e.significance").alias("significance"),
        F.col("e.tsunami").alias("tsunami_flag"),
        F.col("e.felt_reports").alias("felt_reports"),
        F.col("e.latitude").alias("latitude"),
        F.col("e.longitude").alias("longitude"),
        F.col("w.temperature_c").alias("temperature_c"),
        F.col("w.relative_humidity_pct").alias("relative_humidity_pct"),
        F.col("w.precipitation_mm").alias("precipitation_mm"),
        F.col("w.wind_speed_kmh").alias("wind_speed_kmh"),
        F.col("w.elevation_m").alias("elevation_m")))
save(fact, "fact_earthquake")

# COMMAND ----------

display(spark.sql(f"""
    SELECT f.event_id, d.full_date, r.region_name, m.class_name, f.magnitude, c.category AS weather, f.temperature_c
    FROM {T('fact_earthquake')} f
    JOIN {T('dim_date')} d USING (date_key)
    JOIN {T('dim_region')} r USING (region_key)
    JOIN {T('dim_magnitude_class')} m USING (mag_class_key)
    JOIN {T('dim_weather_condition')} c USING (weather_condition_key)
    ORDER BY f.magnitude DESC LIMIT 20"""))
