# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Ingest to landing zone (raw JSON)
# MAGIC Pulls the USGS earthquake feed and an Open-Meteo weather snapshot for each quake, and writes
# MAGIC the **raw JSON** into the landing Volume. Same logic as `src/ingest.py` (retries, backoff, atomic writes).
# MAGIC
# MAGIC *If your workspace blocks outbound internet, this notebook stops with a clear message -
# MAGIC upload the files produced by `src/ingest.py` into the Volume instead (see README).*

# COMMAND ----------

dbutils.widgets.text("feed", "2.5_day")
dbutils.widgets.text("min_magnitude", "0")
dbutils.widgets.text("max_events", "50")

CATALOG, SCHEMA, VOLUME = "workspace", "quake_weather", "landing"
LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
FEED = dbutils.widgets.get("feed")
MIN_MAG = float(dbutils.widgets.get("min_magnitude"))
MAX_EVENTS = int(dbutils.widgets.get("max_events"))

# COMMAND ----------

import json, os, random, re, time
from datetime import datetime, timezone
import requests

USGS_URL = "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/{feed}.geojson"
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
CURRENT_VARS = "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m,weather_code"

assert re.match(r"^(significant|4\.5|2\.5|1\.0|all)_(hour|day|week|month)$", FEED), f"bad feed: {FEED}"


def fetch_json(url, params=None, max_retries=5, base_delay=1.0, max_delay=60.0, timeout=30):
    """GET with exponential backoff + jitter; honours Retry-After on HTTP 429."""
    for attempt in range(1, max_retries + 1):
        retry_after, reason = None, ""
        try:
            r = requests.get(url, params=params, timeout=timeout,
                             headers={"User-Agent": "quake-weather-pipeline/1.0 (student project)"})
        except (requests.ConnectionError, requests.Timeout) as exc:
            reason = f"network error: {type(exc).__name__}"
        else:
            if r.status_code == 200:
                return r.json()
            if r.status_code == 429 or r.status_code >= 500:
                reason = f"HTTP {r.status_code}"
                ra = r.headers.get("Retry-After")
                retry_after = float(ra) if ra and ra.isdigit() else None
            else:
                raise RuntimeError(f"HTTP {r.status_code} from {r.url}: {r.text[:200]}")
        if attempt == max_retries:
            raise RuntimeError(f"giving up on {url} after {max_retries} attempts ({reason}). "
                               "If this is a network error your workspace may block outbound internet - "
                               "upload the JSON files from src/ingest.py into the landing Volume instead.")
        wait = min(retry_after if retry_after is not None else base_delay * 2 ** (attempt - 1), max_delay)
        time.sleep(wait + random.uniform(0, 0.5))


def write_json(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(obj, fh, ensure_ascii=False)
    os.replace(tmp, path)

# COMMAND ----------

stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

payload = fetch_json(USGS_URL.format(feed=FEED))
assert payload.get("type") == "FeatureCollection", "unexpected USGS payload"
write_json(f"{LANDING}/usgs/usgs_{FEED}_{stamp}.geojson", payload)
print(f"USGS: saved {len(payload['features'])} events")

# COMMAND ----------

events = [f for f in payload["features"]
          if f.get("id") and (f.get("geometry") or {}).get("coordinates") and ((f["properties"].get("mag") or 0) >= MIN_MAG)]
events.sort(key=lambda f: f["properties"].get("mag") or 0, reverse=True)
events = events[:MAX_EVENTS]

already = {n.name.split("_")[1] for n in dbutils.fs.ls(f"{LANDING}/weather") if n.name.startswith("weather_")}
fetched = failed = 0
for f in events:
    eid = f["id"]
    if eid in already:
        continue                                   # don't re-spend API quota on known events
    lon, lat = f["geometry"]["coordinates"][:2]
    try:
        wx = fetch_json(OPEN_METEO_URL, {"latitude": lat, "longitude": lon, "current": CURRENT_VARS, "timezone": "UTC"})
    except Exception as exc:                        # one bad lookup must not kill the run
        print(f"weather failed for {eid}: {exc}")
        failed += 1
        continue
    write_json(f"{LANDING}/weather/weather_{eid}_{stamp}.json", {
        "event_id": eid,
        "fetched_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "request": {"latitude": lat, "longitude": lon},
        "response": wx,
    })
    fetched += 1
    time.sleep(0.25)

print(f"weather: {fetched} fetched, {failed} failed, {len(events) - fetched - failed} already present")
if failed and not fetched:
    raise RuntimeError("all weather lookups failed")
