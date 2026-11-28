-- databricks_create_tables.sql : REFERENCE DDL for the Delta tables in workspace.quake_weather.
-- The notebooks (02-04) create/overwrite these tables themselves with the schemas below, so you do NOT need
-- to run this file for the pipeline to work. It is here as documentation of the Databricks data model
-- (the local SQLite/3NF version is sql/create_tables.sql).
-- Primary/foreign keys in Unity Catalog are informational only (not enforced); the pipeline enforces
-- them through MERGE logic and the checks in 05_quality_checks.

-- BRONZE ---------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS workspace.quake_weather.bronze_usgs_raw (
  raw_json STRING, source_file STRING, file_modified_at TIMESTAMP, ingested_at TIMESTAMP) USING DELTA;
CREATE TABLE IF NOT EXISTS workspace.quake_weather.bronze_weather_raw (
  raw_json STRING, source_file STRING, file_modified_at TIMESTAMP, ingested_at TIMESTAMP) USING DELTA;

-- SILVER ---------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS workspace.quake_weather.silver_earthquake (
  event_id STRING NOT NULL, magnitude DOUBLE, mag_type STRING, event_type STRING, net_code STRING,
  place STRING, event_time TIMESTAMP, updated_time TIMESTAMP, latitude DOUBLE, longitude DOUBLE, depth_km DOUBLE,
  significance INT, tsunami INT, felt_reports INT, alert_level STRING, status STRING, url STRING,
  source_file STRING, ingested_at TIMESTAMP, region STRING, place_detail STRING,
  CONSTRAINT pk_silver_eq PRIMARY KEY (event_id)) USING DELTA;

CREATE TABLE IF NOT EXISTS workspace.quake_weather.silver_weather (
  event_id STRING NOT NULL, fetched_at TIMESTAMP, observed_time TIMESTAMP, temperature_c DOUBLE,
  relative_humidity_pct DOUBLE, precipitation_mm DOUBLE, wind_speed_kmh DOUBLE, weather_code INT,
  elevation_m DOUBLE, source_file STRING, ingested_at TIMESTAMP,
  CONSTRAINT pk_silver_wx PRIMARY KEY (event_id)) USING DELTA;

-- GOLD (star schema) ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS workspace.quake_weather.dim_date (
  date_key INT, full_date DATE, year INT, quarter INT, month INT, month_name STRING,
  day INT, day_of_week INT, day_name STRING, is_weekend INT) USING DELTA;
CREATE TABLE IF NOT EXISTS workspace.quake_weather.dim_time_of_day (time_key INT, hour INT, day_part STRING) USING DELTA;
CREATE TABLE IF NOT EXISTS workspace.quake_weather.dim_region (region_key BIGINT, region_name STRING) USING DELTA;
CREATE TABLE IF NOT EXISTS workspace.quake_weather.dim_magnitude_class (
  mag_class_key INT, class_name STRING, min_magnitude DOUBLE, max_magnitude DOUBLE) USING DELTA;
CREATE TABLE IF NOT EXISTS workspace.quake_weather.dim_weather_condition (
  weather_condition_key INT, description STRING, category STRING) USING DELTA;

CREATE TABLE IF NOT EXISTS workspace.quake_weather.fact_earthquake (
  event_id STRING, date_key INT, time_key INT, region_key BIGINT, mag_class_key INT, weather_condition_key INT,
  magnitude DOUBLE, depth_km DOUBLE, significance INT, tsunami_flag INT, felt_reports INT,
  latitude DOUBLE, longitude DOUBLE, temperature_c DOUBLE, relative_humidity_pct DOUBLE,
  precipitation_mm DOUBLE, wind_speed_kmh DOUBLE, elevation_m DOUBLE) USING DELTA;
