# Deduplication strategy

USGS feeds are **overlapping and revised**: the `2.5_day` feed re-sends the same events every time you poll it, and USGS later *updates* an event (magnitude, location, `status` automatic -> reviewed). The pipeline must therefore be idempotent (re-running changes nothing) and must keep the *latest* version of each event.

| Level | Key | Rule | Where |
|---|---|---|---|
| **File** | `sha256` of file bytes | A file with identical content is never loaded twice (`ingestion_file.sha256` is UNIQUE). | `load_raw.py` |
| **File (Databricks)** | `source_file` path | Bronze only appends files whose path is not already in the table (left-anti join). | `02_bronze.py` |
| **Event** | `event_id` (USGS `id`) | `earthquake` has `event_id` as PRIMARY KEY. An incoming row replaces the stored one **only if its `updated` timestamp is newer** (`ON CONFLICT ... DO UPDATE ... WHERE excluded.updated_time_utc > earthquake.updated_time_utc`). Older or identical re-deliveries are counted as `unchanged`. | `load_raw.py` |
| **Event (Databricks)** | `event_id` | Inside a batch: `row_number() OVER (PARTITION BY event_id ORDER BY updated_time DESC, ingested_at DESC)` keeps the newest revision. Across batches: Delta `MERGE` with `WHEN MATCHED AND s.updated_time > t.updated_time THEN UPDATE`. | `03_silver.py` |
| **Weather** | `event_id` | One snapshot per event; replaced only by a later `fetched_at`. The ingest script also skips weather calls for events already in the landing zone (saves API quota). | `load_raw.py`, `03_silver.py`, `ingest.py` |
| **Gold** | `event_id` | Full refresh from silver each run, so the fact table has exactly one row per event. Verified by a quality check. | `04_gold_star_schema.py` |

**Why `updated` and not `time`?** `time` (when the quake happened) never changes, so it can't tell a revision from a duplicate. `updated` moves forward on every revision.

**Raw history is kept.** Dedup only affects the normalized / silver / gold layers. The raw JSON in the landing zone and bronze Delta table is append-only, so every earlier revision of an event can still be audited or replayed.

**Rejected records** (missing id, missing/invalid coordinates, magnitude outside -2..10, weather for an unknown event) are written to `rejected_record` / `silver_rejected` instead of crashing the load.

## Proof (from the sample data in `landing_zone/`)
* Two USGS files contain `ci40000001`; the second has the revised M4.7 / `reviewed` version -> the table keeps M4.7.
* Re-loading both files gives `{"skipped_file": 2}` and no row changes.
* `bad0001` (no geometry) lands in `rejected_record`.
These are asserted in `tests/test_pipeline.py`.
