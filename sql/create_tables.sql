-- create_tables.sql : normalized (3NF) schema for the Earthquake & Weather pipeline.
-- Runs as-is on SQLite (used by src/load_raw.py for local testing).
-- The Databricks/Delta equivalent lives in sql/databricks_create_tables.sql.
--
-- 3NF notes
--   * Repeating text values (region, network, magnitude type, event type) are lookup tables.
--   * USGS "place" is split into place_detail + region so no column is derived from another
--     non-key column (place = place_detail || ', ' || region).
--   * weather_code(description, category) depends on the code, not on the observation.

PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS ingestion_file (            -- file-level lineage + idempotency
    file_id       INTEGER PRIMARY KEY,
    source        TEXT NOT NULL CHECK (source IN ('usgs', 'open-meteo')),
    file_name     TEXT NOT NULL,
    sha256        TEXT NOT NULL UNIQUE,                 -- same bytes are never loaded twice
    record_count  INTEGER NOT NULL DEFAULT 0,
    loaded_at     TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS region          (region_id         INTEGER PRIMARY KEY, region_name TEXT NOT NULL UNIQUE);
CREATE TABLE IF NOT EXISTS network         (network_id        INTEGER PRIMARY KEY, net_code    TEXT NOT NULL UNIQUE);
CREATE TABLE IF NOT EXISTS magnitude_type  (mag_type_id       INTEGER PRIMARY KEY, mag_type    TEXT NOT NULL UNIQUE);
CREATE TABLE IF NOT EXISTS event_type      (event_type_id     INTEGER PRIMARY KEY, event_type  TEXT NOT NULL UNIQUE);

CREATE TABLE IF NOT EXISTS weather_code (               -- WMO weather interpretation codes
    weather_code INTEGER PRIMARY KEY,
    description  TEXT NOT NULL,
    category     TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS earthquake (
    event_id          TEXT PRIMARY KEY,                 -- USGS id, the natural/business key
    magnitude         REAL,
    mag_type_id       INTEGER REFERENCES magnitude_type (mag_type_id),
    event_type_id     INTEGER REFERENCES event_type (event_type_id),
    network_id        INTEGER REFERENCES network (network_id),
    region_id         INTEGER REFERENCES region (region_id),
    place_detail      TEXT,
    event_time_utc    TEXT NOT NULL,                    -- ISO-8601, e.g. 2026-11-28T03:41:12Z
    updated_time_utc  TEXT NOT NULL,                    -- USGS revision time; drives deduplication
    latitude          REAL NOT NULL CHECK (latitude  BETWEEN  -90 AND  90),
    longitude         REAL NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    depth_km          REAL,
    significance      INTEGER,
    tsunami           INTEGER CHECK (tsunami IN (0, 1)),
    felt_reports      INTEGER,
    alert_level       TEXT,
    status            TEXT,                             -- automatic | reviewed
    url               TEXT,
    source_file_id    INTEGER REFERENCES ingestion_file (file_id),
    first_loaded_at   TEXT NOT NULL,
    last_loaded_at    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS weather_observation (        -- latest weather snapshot per earthquake
    event_id               TEXT PRIMARY KEY REFERENCES earthquake (event_id),
    observed_time_utc      TEXT,
    fetched_at_utc         TEXT NOT NULL,
    temperature_c          REAL,
    relative_humidity_pct  REAL,
    precipitation_mm       REAL,
    wind_speed_kmh         REAL,
    weather_code           INTEGER REFERENCES weather_code (weather_code),
    elevation_m            REAL,
    source_file_id         INTEGER REFERENCES ingestion_file (file_id)
);

CREATE TABLE IF NOT EXISTS rejected_record (            -- data-quality quarantine
    rejected_id     INTEGER PRIMARY KEY,
    source_file_id  INTEGER REFERENCES ingestion_file (file_id),
    event_id        TEXT,
    reason          TEXT NOT NULL,
    raw_json        TEXT,
    rejected_at     TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS ix_earthquake_time   ON earthquake (event_time_utc);
CREATE INDEX IF NOT EXISTS ix_earthquake_region ON earthquake (region_id);

-- WMO weather codes returned by Open-Meteo
INSERT OR IGNORE INTO weather_code (weather_code, description, category) VALUES
 (0,'Clear sky','Clear'),(1,'Mainly clear','Clear'),(2,'Partly cloudy','Cloudy'),(3,'Overcast','Cloudy'),
 (45,'Fog','Fog'),(48,'Depositing rime fog','Fog'),
 (51,'Light drizzle','Drizzle'),(53,'Moderate drizzle','Drizzle'),(55,'Dense drizzle','Drizzle'),
 (56,'Light freezing drizzle','Drizzle'),(57,'Dense freezing drizzle','Drizzle'),
 (61,'Slight rain','Rain'),(63,'Moderate rain','Rain'),(65,'Heavy rain','Rain'),
 (66,'Light freezing rain','Rain'),(67,'Heavy freezing rain','Rain'),
 (71,'Slight snow fall','Snow'),(73,'Moderate snow fall','Snow'),(75,'Heavy snow fall','Snow'),(77,'Snow grains','Snow'),
 (80,'Slight rain showers','Showers'),(81,'Moderate rain showers','Showers'),(82,'Violent rain showers','Showers'),
 (85,'Slight snow showers','Showers'),(86,'Heavy snow showers','Showers'),
 (95,'Thunderstorm','Thunderstorm'),(96,'Thunderstorm with slight hail','Thunderstorm'),(99,'Thunderstorm with heavy hail','Thunderstorm');
