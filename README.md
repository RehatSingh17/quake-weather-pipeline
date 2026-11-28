# Earthquake & Weather Pipeline (Track A)

End-to-end data platform: **USGS earthquakes -> Open-Meteo weather at each epicentre -> Databricks medallion (Bronze / Silver / Gold) -> star schema -> dashboard**, automated with a scheduled Databricks Job.

Author: _<your name>_ | Platform: Databricks Free Edition | Demo video: _<link>_

![architecture](docs/architecture.png)

## Data sources (no API key needed)
* [USGS Earthquake GeoJSON feeds](https://earthquake.usgs.gov/earthquakes/feed/v1.0/) - nested GeoJSON, coordinates in `geometry.coordinates = [lon, lat, depth_km]`
* [Open-Meteo Forecast API](https://open-meteo.com/en/docs) - current temperature, humidity, precipitation, wind and WMO weather code at the quake's lat/lon

> Weather is the *current* conditions at ingestion time, so it is within hours of the quake for the hourly/daily feeds - it is context, not the exact weather at the moment of rupture.

## Repository layout
```
src/
  ingest.py              Week 4  API ingestion (retries, backoff, atomic writes, schema-drift warnings)
  load_raw.py            Week 4  raw JSON -> normalized 3NF tables (SQLite, local), with dedup + rejects
  transform_star.py      Week 5  3NF -> star schema (SQLite, local)
  databricks/            Week 5  the production pipeline as Databricks notebooks
    00_setup  01_ingest_to_landing  02_bronze  03_silver  04_gold_star_schema  05_quality_checks
sql/
  create_tables.sql             3NF DDL                       create_star_schema.sql / transform_star.sql  star schema
  databricks_create_tables.sql  Delta DDL (reference)          dashboard_queries.sql                        dashboard datasets
docs/                   ER diagram, star schema diagram, architecture, dedup strategy, demo script
landing_zone/           raw JSON written by ingest.py (usgs/ and weather/)
resources/databricks_job.json   Job definition (6 tasks, hourly schedule)
tests/                  pytest suite + synthetic sample data
```

## Run locally (Week 4)
```bash
pip install -r requirements.txt
python src/ingest.py --feed 2.5_day --max-events 25   # -> landing_zone/
python src/load_raw.py                                 # -> data/quake.db (3NF)
python src/transform_star.py                           # -> star schema in the same db
pytest -q
```

## Data model
* **3NF** ([docs/er_diagram_3nf.png](docs/er_diagram_3nf.png), [sql/create_tables.sql](sql/create_tables.sql)): `earthquake`, `weather_observation`, lookups (`region`, `network`, `magnitude_type`, `event_type`, `weather_code`), plus `ingestion_file` (lineage) and `rejected_record` (quarantine).
* **Star schema** ([docs/star_schema_diagram.png](docs/star_schema_diagram.png)): `fact_earthquake` (one row per earthquake) with `dim_date`, `dim_time_of_day`, `dim_region`, `dim_magnitude_class`, `dim_weather_condition`.

## Deduplication
Overlapping feeds and USGS revisions are handled at file level (hash / path) and event level (`event_id` + newer `updated` wins). Full details: [docs/deduplication_strategy.md](docs/deduplication_strategy.md).

## Databricks pipeline (Week 5)
| Task | Notebook | What it does |
|---|---|---|
| setup | `00_setup` | schema `workspace.quake_weather` + landing Volume |
| ingest | `01_ingest_to_landing` | API -> raw JSON in the Volume (retries, backoff) |
| bronze | `02_bronze` | append-only Delta, raw JSON + lineage; only new files |
| silver | `03_silver` | explicit schema parse, validation -> `silver_rejected`, `MERGE` dedup |
| gold | `04_gold_star_schema` | dims + `fact_earthquake` (idempotent full refresh) |
| quality | `05_quality_checks` | uniqueness, ranges, referential integrity; fails the job on error |

Scheduled hourly via [resources/databricks_job.json](resources/databricks_job.json). Dashboard datasets: [sql/dashboard_queries.sql](sql/dashboard_queries.sql).

## Reliability & security
* Retries with exponential backoff + jitter, `Retry-After` honoured on HTTP 429; one failed weather lookup never aborts the run.
* Schema evolution: raw payload always stored untouched; unknown fields only log a warning; silver parses by explicit schema so new fields are ignored safely.
* Data quality: validation rules at load, quarantine tables, post-load checks that fail the Job.
* Secrets: no credentials are needed; for any future keyed API use environment variables or `dbutils.secrets`, never commit them (`.env` is git-ignored).

## Testing
`pytest -q` covers retry/backoff, schema drift, 3NF load, dedup (revised event wins, reload is a no-op, bad record rejected) and the star-schema build. The Databricks notebooks' parsing/transform logic was also exercised on the same sample data with a local PySpark session.
