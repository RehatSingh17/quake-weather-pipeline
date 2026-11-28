-- dashboard_queries.sql : datasets for the Databricks AI/BI dashboard (run against workspace.quake_weather).
-- In the dashboard editor: Data tab -> "Create from SQL" -> paste one query per dataset.

-- 1. KPI counters --------------------------------------------------------------------------
SELECT COUNT(*)                         AS total_earthquakes,
       ROUND(AVG(magnitude), 2)         AS avg_magnitude,
       MAX(magnitude)                   AS max_magnitude,
       SUM(tsunami_flag)                AS tsunami_warnings
FROM workspace.quake_weather.fact_earthquake;

-- 2. Earthquakes per day, by magnitude class (stacked bar) -----------------------------------
SELECT d.full_date, m.class_name, COUNT(*) AS earthquakes
FROM workspace.quake_weather.fact_earthquake f
JOIN workspace.quake_weather.dim_date d            USING (date_key)
JOIN workspace.quake_weather.dim_magnitude_class m USING (mag_class_key)
GROUP BY d.full_date, m.class_name
ORDER BY d.full_date;

-- 3. Top regions by activity (horizontal bar) ------------------------------------------------
SELECT r.region_name, COUNT(*) AS earthquakes, ROUND(AVG(f.magnitude), 2) AS avg_magnitude
FROM workspace.quake_weather.fact_earthquake f
JOIN workspace.quake_weather.dim_region r USING (region_key)
GROUP BY r.region_name
ORDER BY earthquakes DESC
LIMIT 10;

-- 4. Weather at the epicentre (donut / bar) ---------------------------------------------------
SELECT c.category AS weather, COUNT(*) AS earthquakes, ROUND(AVG(f.temperature_c), 1) AS avg_temp_c
FROM workspace.quake_weather.fact_earthquake f
JOIN workspace.quake_weather.dim_weather_condition c USING (weather_condition_key)
GROUP BY c.category
ORDER BY earthquakes DESC;

-- 5. Map: epicentres sized by magnitude (point map: latitude / longitude / size = magnitude) ---
SELECT f.event_id, f.latitude, f.longitude, f.magnitude, f.depth_km, c.description AS weather, f.temperature_c
FROM workspace.quake_weather.fact_earthquake f
JOIN workspace.quake_weather.dim_weather_condition c USING (weather_condition_key);

-- 6. Does depth/temperature relate to magnitude? (scatter) ------------------------------------
SELECT magnitude, depth_km, temperature_c, wind_speed_kmh
FROM workspace.quake_weather.fact_earthquake
WHERE temperature_c IS NOT NULL;

-- 7. Activity by part of day (UTC) ------------------------------------------------------------
SELECT t.day_part, COUNT(*) AS earthquakes
FROM workspace.quake_weather.fact_earthquake f
JOIN workspace.quake_weather.dim_time_of_day t USING (time_key)
GROUP BY t.day_part;

-- 8. Strongest recent events (table) ------------------------------------------------------------
SELECT d.full_date, f.event_id, r.region_name, f.magnitude, m.class_name, f.depth_km,
       c.description AS weather, f.temperature_c, f.wind_speed_kmh
FROM workspace.quake_weather.fact_earthquake f
JOIN workspace.quake_weather.dim_date d              USING (date_key)
JOIN workspace.quake_weather.dim_region r            USING (region_key)
JOIN workspace.quake_weather.dim_magnitude_class m   USING (mag_class_key)
JOIN workspace.quake_weather.dim_weather_condition c USING (weather_condition_key)
ORDER BY f.magnitude DESC
LIMIT 15;
