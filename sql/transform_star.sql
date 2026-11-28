-- transform_star.sql : rebuild the star schema from the 3NF tables (full refresh, idempotent).
-- Run after create_star_schema.sql. Executed by src/transform_star.py.

DELETE FROM fact_earthquake;

-- dim_date: every calendar day that has at least one earthquake
INSERT OR IGNORE INTO dim_date
SELECT DISTINCT
    CAST(strftime('%Y%m%d', event_time_utc) AS INTEGER),
    date(event_time_utc),
    CAST(strftime('%Y', event_time_utc) AS INTEGER),
    (CAST(strftime('%m', event_time_utc) AS INTEGER) + 2) / 3,
    CAST(strftime('%m', event_time_utc) AS INTEGER),
    substr('JanFebMarAprMayJunJulAugSepOctNovDec', (CAST(strftime('%m', event_time_utc) AS INTEGER) - 1) * 3 + 1, 3),
    CAST(strftime('%d', event_time_utc) AS INTEGER),
    CAST(strftime('%w', event_time_utc) AS INTEGER),
    substr('SunMonTueWedThuFriSat', CAST(strftime('%w', event_time_utc) AS INTEGER) * 3 + 1, 3),
    CASE WHEN strftime('%w', event_time_utc) IN ('0', '6') THEN 1 ELSE 0 END
FROM earthquake;

INSERT OR IGNORE INTO dim_region (region_name) SELECT region_name FROM region;
INSERT OR IGNORE INTO dim_region (region_name) VALUES ('Unknown');

INSERT OR REPLACE INTO dim_weather_condition (weather_condition_key, description, category)
SELECT weather_code, description, category FROM weather_code;
INSERT OR REPLACE INTO dim_weather_condition VALUES (-1, 'Unknown', 'Unknown');

INSERT INTO fact_earthquake
SELECT
    e.event_id,
    CAST(strftime('%Y%m%d', e.event_time_utc) AS INTEGER),
    CAST(strftime('%H', e.event_time_utc) AS INTEGER),
    COALESCE(dr.region_key, (SELECT region_key FROM dim_region WHERE region_name = 'Unknown')),
    COALESCE(mc.mag_class_key, 0),
    COALESCE(w.weather_code, -1),
    e.magnitude, e.depth_km, e.significance, e.tsunami, e.felt_reports,
    e.latitude, e.longitude,
    w.temperature_c, w.relative_humidity_pct, w.precipitation_mm, w.wind_speed_kmh, w.elevation_m
FROM earthquake e
LEFT JOIN region r                 ON r.region_id = e.region_id
LEFT JOIN dim_region dr            ON dr.region_name = r.region_name
LEFT JOIN dim_magnitude_class mc   ON mc.mag_class_key > 0 AND e.magnitude >= mc.min_magnitude AND e.magnitude < mc.max_magnitude
LEFT JOIN weather_observation w    ON w.event_id = e.event_id;
