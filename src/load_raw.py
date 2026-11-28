#!/usr/bin/env python3
"""load_raw.py - load landing-zone JSON into the normalized (3NF) SQLite tables.

  python src/load_raw.py --db data/quake.db --landing-zone landing_zone

Deduplication (see docs/deduplication_strategy.md)
  * File level  : sha256 of each file is stored in ingestion_file; identical files are skipped.
  * Event level : earthquake.event_id is the primary key. A re-delivered event only
                  overwrites the stored row when its `updated` time is NEWER (USGS revises
                  magnitude/location/status after the first automatic solution).
  * Weather     : one row per event; replaced only by a later `fetched_at`.
Bad records go to rejected_record instead of crashing the load.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

SQL_DIR = Path(__file__).resolve().parents[1] / "sql"


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def ms_to_iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_place(place: str | None) -> tuple[str | None, str]:
    """'8 km WSW of Ridgecrest, CA' -> ('8 km WSW of Ridgecrest', 'CA'); no comma -> (None, place)."""
    if not place:
        return None, "Unknown"
    if ", " in place:
        detail, region = place.rsplit(", ", 1)
        return detail.strip(), region.strip() or "Unknown"
    return None, place.strip()


def lookup_id(cur: sqlite3.Cursor, table: str, col: str, id_col: str, value: str) -> int:
    cur.execute(f"INSERT OR IGNORE INTO {table} ({col}) VALUES (?)", (value,))
    return cur.execute(f"SELECT {id_col} FROM {table} WHERE {col} = ?", (value,)).fetchone()[0]


def sha256_of(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def register_file(cur: sqlite3.Cursor, source: str, path: Path) -> int | None:
    """Return a new file_id, or None when this exact file was already loaded."""
    digest = sha256_of(path)
    if cur.execute("SELECT 1 FROM ingestion_file WHERE sha256 = ?", (digest,)).fetchone():
        return None
    cur.execute(
        "INSERT INTO ingestion_file (source, file_name, sha256, loaded_at) VALUES (?,?,?,?)",
        (source, path.name, digest, now_iso()),
    )
    return cur.lastrowid


def reject(cur, file_id, event_id, reason, raw) -> None:
    cur.execute(
        "INSERT INTO rejected_record (source_file_id, event_id, reason, raw_json, rejected_at) VALUES (?,?,?,?,?)",
        (file_id, event_id, reason, json.dumps(raw)[:4000], now_iso()),
    )


def validate_feature(f: dict) -> str | None:
    """Return a rejection reason, or None if the feature is loadable."""
    props = f.get("properties") or {}
    coords = (f.get("geometry") or {}).get("coordinates")
    if not f.get("id"):
        return "missing id"
    if not coords or len(coords) < 2:
        return "missing coordinates"
    lon, lat = coords[0], coords[1]
    if not (-90 <= lat <= 90 and -180 <= lon <= 180):
        return "coordinates out of range"
    if props.get("time") is None or props.get("updated") is None:
        return "missing time/updated"
    mag = props.get("mag")
    if mag is not None and not (-2 <= mag <= 10):
        return "magnitude out of range"
    return None


def load_usgs_file(cur: sqlite3.Cursor, path: Path) -> dict:
    file_id = register_file(cur, "usgs", path)
    if file_id is None:
        return {"skipped_file": 1}
    payload = json.loads(path.read_text(encoding="utf-8"))
    stats = {"inserted": 0, "updated": 0, "unchanged": 0, "rejected": 0}
    features = payload.get("features", [])
    cur.execute("UPDATE ingestion_file SET record_count = ? WHERE file_id = ?", (len(features), file_id))

    for f in features:
        reason = validate_feature(f)
        if reason:
            reject(cur, file_id, f.get("id"), reason, f)
            stats["rejected"] += 1
            continue
        p, (lon, lat, *rest) = f["properties"], f["geometry"]["coordinates"]
        depth = rest[0] if rest else None
        updated = ms_to_iso(p["updated"])
        existing = cur.execute("SELECT updated_time_utc FROM earthquake WHERE event_id = ?", (f["id"],)).fetchone()
        if existing and updated <= existing[0]:
            stats["unchanged"] += 1
            continue

        detail, region = parse_place(p.get("place"))
        row = (
            f["id"], p.get("mag"),
            lookup_id(cur, "magnitude_type", "mag_type", "mag_type_id", p.get("magType") or "unknown"),
            lookup_id(cur, "event_type", "event_type", "event_type_id", p.get("type") or "earthquake"),
            lookup_id(cur, "network", "net_code", "network_id", p.get("net") or "unknown"),
            lookup_id(cur, "region", "region_name", "region_id", region),
            detail, ms_to_iso(p["time"]), updated, lat, lon, depth,
            p.get("sig"), p.get("tsunami"), p.get("felt"), p.get("alert"), p.get("status"), p.get("url"),
            file_id, now_iso(), now_iso(),
        )
        cur.execute(
            """INSERT INTO earthquake (event_id, magnitude, mag_type_id, event_type_id, network_id, region_id,
                   place_detail, event_time_utc, updated_time_utc, latitude, longitude, depth_km, significance,
                   tsunami, felt_reports, alert_level, status, url, source_file_id, first_loaded_at, last_loaded_at)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
               ON CONFLICT(event_id) DO UPDATE SET
                   magnitude=excluded.magnitude, mag_type_id=excluded.mag_type_id,
                   event_type_id=excluded.event_type_id, network_id=excluded.network_id,
                   region_id=excluded.region_id, place_detail=excluded.place_detail,
                   event_time_utc=excluded.event_time_utc, updated_time_utc=excluded.updated_time_utc,
                   latitude=excluded.latitude, longitude=excluded.longitude, depth_km=excluded.depth_km,
                   significance=excluded.significance, tsunami=excluded.tsunami,
                   felt_reports=excluded.felt_reports, alert_level=excluded.alert_level,
                   status=excluded.status, url=excluded.url, source_file_id=excluded.source_file_id,
                   last_loaded_at=excluded.last_loaded_at
               WHERE excluded.updated_time_utc > earthquake.updated_time_utc""",
            row,
        )
        stats["updated" if existing else "inserted"] += 1
    return stats


def load_weather_file(cur: sqlite3.Cursor, path: Path) -> dict:
    file_id = register_file(cur, "open-meteo", path)
    if file_id is None:
        return {"skipped_file": 1}
    rec = json.loads(path.read_text(encoding="utf-8"))
    cur.execute("UPDATE ingestion_file SET record_count = 1 WHERE file_id = ?", (file_id,))
    event_id = rec.get("event_id")
    resp = rec.get("response") or {}
    cur_w = resp.get("current")
    if not cur.execute("SELECT 1 FROM earthquake WHERE event_id = ?", (event_id,)).fetchone():
        reject(cur, file_id, event_id, "weather for unknown event", rec)
        return {"rejected": 1}
    if not cur_w:
        reject(cur, file_id, event_id, "weather response has no 'current' block", rec)
        return {"rejected": 1}

    observed = cur_w.get("time")
    if observed and len(observed) == 16:
        observed += ":00Z"
    code = cur_w.get("weather_code")
    if code is not None and not cur.execute("SELECT 1 FROM weather_code WHERE weather_code = ?", (code,)).fetchone():
        code = None  # unseen WMO code: keep the measurements, map condition to Unknown
    cur.execute(
        """INSERT INTO weather_observation (event_id, observed_time_utc, fetched_at_utc, temperature_c,
               relative_humidity_pct, precipitation_mm, wind_speed_kmh, weather_code, elevation_m, source_file_id)
           VALUES (?,?,?,?,?,?,?,?,?,?)
           ON CONFLICT(event_id) DO UPDATE SET
               observed_time_utc=excluded.observed_time_utc, fetched_at_utc=excluded.fetched_at_utc,
               temperature_c=excluded.temperature_c, relative_humidity_pct=excluded.relative_humidity_pct,
               precipitation_mm=excluded.precipitation_mm, wind_speed_kmh=excluded.wind_speed_kmh,
               weather_code=excluded.weather_code, elevation_m=excluded.elevation_m,
               source_file_id=excluded.source_file_id
           WHERE excluded.fetched_at_utc > weather_observation.fetched_at_utc""",
        (event_id, observed, rec.get("fetched_at"), cur_w.get("temperature_2m"),
         cur_w.get("relative_humidity_2m"), cur_w.get("precipitation"), cur_w.get("wind_speed_10m"),
         code, resp.get("elevation"), file_id),
    )
    return {"loaded": 1}


def connect(db_path: str) -> sqlite3.Connection:
    if db_path != ":memory:":
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.executescript((SQL_DIR / "create_tables.sql").read_text(encoding="utf-8"))
    return conn


def load_all(db_path: str, landing: str) -> dict:
    conn = connect(db_path)
    cur = conn.cursor()
    totals = {"usgs": {}, "weather": {}}
    land = Path(landing)
    # USGS first (events must exist before weather rows can reference them); oldest file first.
    for path in sorted((land / "usgs").glob("*.geojson")):
        for k, v in load_usgs_file(cur, path).items():
            totals["usgs"][k] = totals["usgs"].get(k, 0) + v
    for path in sorted((land / "weather").glob("*.json")):
        for k, v in load_weather_file(cur, path).items():
            totals["weather"][k] = totals["weather"].get(k, 0) + v
    conn.commit()
    conn.close()
    return totals


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", default="data/quake.db")
    ap.add_argument("--landing-zone", default="landing_zone")
    args = ap.parse_args(argv)
    print(json.dumps(load_all(args.db, args.landing_zone), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
