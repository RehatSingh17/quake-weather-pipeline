# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Data quality checks
# MAGIC Fails the job (raises) if a hard check fails, so bad data never reaches the dashboard unnoticed.

# COMMAND ----------

CATALOG, SCHEMA = "workspace", "quake_weather"
T = lambda name: f"{CATALOG}.{SCHEMA}.{name}"
q = lambda sql: spark.sql(sql).collect()[0][0]

checks = {   # name -> (value, must equal 0)
    "bronze has data":                       0 if q(f"SELECT COUNT(*) FROM {T('bronze_usgs_raw')}") > 0 else 1,
    "silver_earthquake: null event_id":      q(f"SELECT COUNT(*) FROM {T('silver_earthquake')} WHERE event_id IS NULL"),
    "silver_earthquake: duplicate event_id": q(f"SELECT COUNT(*) - COUNT(DISTINCT event_id) FROM {T('silver_earthquake')}"),
    "silver_earthquake: bad lat/lon":        q(f"SELECT COUNT(*) FROM {T('silver_earthquake')} WHERE latitude NOT BETWEEN -90 AND 90 OR longitude NOT BETWEEN -180 AND 180"),
    "silver_earthquake: bad magnitude":      q(f"SELECT COUNT(*) FROM {T('silver_earthquake')} WHERE magnitude NOT BETWEEN -2 AND 10"),
    "silver_weather: duplicate event_id":    q(f"SELECT COUNT(*) - COUNT(DISTINCT event_id) FROM {T('silver_weather')}"),
    "fact rows != silver rows":              abs(q(f"SELECT COUNT(*) FROM {T('fact_earthquake')}") - q(f"SELECT COUNT(*) FROM {T('silver_earthquake')}")),
    "fact: null foreign keys":               q(f"SELECT COUNT(*) FROM {T('fact_earthquake')} WHERE date_key IS NULL OR time_key IS NULL OR region_key IS NULL OR mag_class_key IS NULL OR weather_condition_key IS NULL"),
    "fact: orphan date_key":                 q(f"SELECT COUNT(*) FROM {T('fact_earthquake')} f LEFT JOIN {T('dim_date')} d USING (date_key) WHERE d.date_key IS NULL"),
    "fact: orphan region_key":               q(f"SELECT COUNT(*) FROM {T('fact_earthquake')} f LEFT JOIN {T('dim_region')} d USING (region_key) WHERE d.region_key IS NULL"),
    "fact: duplicate event_id":              q(f"SELECT COUNT(*) - COUNT(DISTINCT event_id) FROM {T('fact_earthquake')}"),
}

failed = {k: v for k, v in checks.items() if v != 0}
for k, v in checks.items():
    print(("FAIL " if v else "PASS "), k, v if v else "")

# soft check (warning only): how many quakes have weather attached
cov = q(f"SELECT ROUND(100 * AVG(CASE WHEN weather_condition_key <> -1 THEN 1 ELSE 0 END), 1) FROM {T('fact_earthquake')}")
print(f"INFO weather coverage: {cov}% of earthquakes have a weather snapshot")

if failed:
    raise Exception(f"Data quality checks failed: {failed}")
