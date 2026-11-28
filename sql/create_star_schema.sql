-- create_star_schema.sql : analytical star schema (SQLite flavour, used locally).
-- Grain of fact_earthquake: ONE ROW PER EARTHQUAKE EVENT (latest revision) with the weather at its epicentre.

CREATE TABLE IF NOT EXISTS dim_date (
    date_key     INTEGER PRIMARY KEY,                   -- yyyymmdd
    full_date    TEXT NOT NULL,
    year         INTEGER, quarter INTEGER, month INTEGER, month_name TEXT,
    day          INTEGER, day_of_week INTEGER, day_name TEXT, is_weekend INTEGER
);

CREATE TABLE IF NOT EXISTS dim_time_of_day (
    time_key  INTEGER PRIMARY KEY,                      -- hour 0-23 (UTC)
    hour      INTEGER NOT NULL,
    day_part  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_region (
    region_key   INTEGER PRIMARY KEY AUTOINCREMENT,
    region_name  TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS dim_magnitude_class (
    mag_class_key  INTEGER PRIMARY KEY,                 -- 0 = unknown
    class_name     TEXT NOT NULL,
    min_magnitude  REAL NOT NULL,
    max_magnitude  REAL NOT NULL                        -- exclusive
);

CREATE TABLE IF NOT EXISTS dim_weather_condition (
    weather_condition_key  INTEGER PRIMARY KEY,         -- = WMO code, -1 = unknown
    description            TEXT NOT NULL,
    category               TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_earthquake (
    event_id               TEXT PRIMARY KEY,            -- degenerate dimension
    date_key               INTEGER NOT NULL REFERENCES dim_date (date_key),
    time_key               INTEGER NOT NULL REFERENCES dim_time_of_day (time_key),
    region_key             INTEGER NOT NULL REFERENCES dim_region (region_key),
    mag_class_key          INTEGER NOT NULL REFERENCES dim_magnitude_class (mag_class_key),
    weather_condition_key  INTEGER NOT NULL REFERENCES dim_weather_condition (weather_condition_key),
    magnitude              REAL,
    depth_km               REAL,
    significance           INTEGER,
    tsunami_flag           INTEGER,
    felt_reports           INTEGER,
    latitude               REAL,
    longitude              REAL,
    temperature_c          REAL,
    relative_humidity_pct  REAL,
    precipitation_mm       REAL,
    wind_speed_kmh         REAL,
    elevation_m            REAL
);

CREATE INDEX IF NOT EXISTS ix_fact_date   ON fact_earthquake (date_key);
CREATE INDEX IF NOT EXISTS ix_fact_region ON fact_earthquake (region_key);

-- static dimensions ---------------------------------------------------------
INSERT OR IGNORE INTO dim_magnitude_class VALUES
 (0,'Unknown',-1000,-999),
 (1,'Micro (<3)',-1000,3),(2,'Minor (3-3.9)',3,4),(3,'Light (4-4.9)',4,5),(4,'Moderate (5-5.9)',5,6),
 (5,'Strong (6-6.9)',6,7),(6,'Major (7-7.9)',7,8),(7,'Great (8+)',8,1000);

WITH RECURSIVE h(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM h WHERE n < 23)
INSERT OR IGNORE INTO dim_time_of_day
SELECT n, n, CASE WHEN n BETWEEN 5 AND 11 THEN 'Morning'
                  WHEN n BETWEEN 12 AND 16 THEN 'Afternoon'
                  WHEN n BETWEEN 17 AND 20 THEN 'Evening'
                  ELSE 'Night' END
FROM h;
