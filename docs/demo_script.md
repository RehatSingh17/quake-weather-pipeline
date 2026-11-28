# 5-minute demo video script

Record with any screen recorder (Zoom/Teams "record", QuickTime, OBS, Loom). Keep a pre-run so nothing loads slowly on camera. Rough timings add up to ~5:00.

| Time | Show | Say (suggested) |
|---|---|---|
| 0:00-0:25 | README + `docs/architecture.png` | "Track A: earthquakes from USGS enriched with Open-Meteo weather, built as a medallion pipeline on Databricks." |
| 0:25-1:15 | Terminal: `python src/ingest.py --feed 2.5_day --max-events 10` then `ls landing_zone/usgs landing_zone/weather` and open one JSON | "The script pulls live data, retries with backoff on 429/5xx, and writes raw JSON to the landing zone." Point out the log line "saved N events" and the weather count. |
| 1:15-2:00 | `python src/load_raw.py` (shows inserted/updated/unchanged/rejected), then run it a **second time** | "Normalized 3NF tables. Running again changes nothing - file hashes and the `updated` timestamp deduplicate." Show `docs/er_diagram_3nf.png` and `docs/deduplication_strategy.md`. |
| 2:00-2:30 | `docs/star_schema_diagram.png` | "Fact table at one row per earthquake, five dimensions." |
| 2:30-3:30 | Databricks: **Jobs & Pipelines** -> `quake_weather_pipeline` -> latest run, the task graph (setup -> ingest -> bronze -> silver -> gold -> quality) and the hourly schedule | "Each notebook is a task; the job runs hourly and retries ingestion." |
| 3:30-4:15 | Databricks **Catalog** -> `workspace.quake_weather`: open `bronze_usgs_raw`, `silver_earthquake`, `fact_earthquake`; run `SELECT COUNT(*)` on each; show the output of `05_quality_checks` (all PASS) | "Bronze = raw, silver = clean and deduplicated, gold = star schema. Quality checks fail the job on bad data." |
| 4:15-5:00 | The AI/BI **dashboard**: KPIs, map, top regions, weather breakdown | Give 2-3 real insights from *your* live data (e.g. "most activity this week was in ..., X% of quakes happened under cloudy skies"). |

Tips: show the date/time on screen so it's clearly live data; if a step is slow, cut it in editing; keep the cursor still while talking.
