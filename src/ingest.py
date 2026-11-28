#!/usr/bin/env python3
"""ingest.py - Track A ingestion: USGS earthquakes + Open-Meteo weather.

Steps
  1. Download a USGS GeoJSON summary feed and save it untouched to landing_zone/usgs/.
  2. For each earthquake, look up the weather at its coordinates from Open-Meteo
     and save the response (wrapped with event metadata) to landing_zone/weather/.

Reliability features
  * retries with exponential backoff + jitter on timeouts, 5xx and HTTP 429
  * honours the Retry-After header when the API sends one
  * atomic file writes (no half-written JSON in the landing zone)
  * schema-drift warnings: unknown/missing fields are logged, never fatal, and the
    raw payload is always preserved so downstream layers can adapt later
  * weather lookups already in the landing zone are skipped (saves API quota)

Neither API needs a key. If you ever switch to a keyed API, read it from an
environment variable (os.environ["MY_KEY"]) - never hard-code or commit it.

Usage
  python src/ingest.py                          # past day, M2.5+, up to 50 events
  python src/ingest.py --feed 4.5_week --max-events 25
  python src/ingest.py --feed all_hour --min-magnitude 1.0 --refresh-weather
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import random
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

LOG = logging.getLogger("ingest")

USGS_URL = "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/{feed}.geojson"
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
CURRENT_VARS = "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m,weather_code"
FEED_PATTERN = re.compile(r"^(significant|4\.5|2\.5|1\.0|all)_(hour|day|week|month)$")

# Properties we know about. Anything else triggers a schema-drift warning.
KNOWN_PROPERTIES = {
    "mag", "place", "time", "updated", "tz", "url", "detail", "felt", "cdi", "mmi",
    "alert", "status", "tsunami", "sig", "net", "code", "ids", "sources", "types",
    "nst", "dmin", "rms", "gap", "magType", "type", "title",
}
REQUIRED_PROPERTIES = {"time", "updated"}


class IngestError(Exception):
    """Raised when an API call cannot be completed after all retries."""


# --------------------------------------------------------------------------- HTTP
def _retry_after_seconds(resp: requests.Response) -> float | None:
    value = resp.headers.get("Retry-After")
    if value and value.isdigit():
        return float(value)
    return None


def fetch_json(
    session: requests.Session,
    url: str,
    params: dict | None = None,
    *,
    max_retries: int = 5,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
    timeout: float = 30.0,
) -> dict:
    """GET a URL and return parsed JSON, retrying transient failures with backoff."""
    for attempt in range(1, max_retries + 1):
        retry_after = None
        try:
            resp = session.get(url, params=params, timeout=timeout)
        except (requests.ConnectionError, requests.Timeout) as exc:
            reason = f"network error: {exc.__class__.__name__}"
        else:
            if resp.status_code == 200:
                try:
                    return resp.json()
                except ValueError as exc:
                    raise IngestError(f"response from {url} was not valid JSON") from exc
            if resp.status_code == 429 or resp.status_code >= 500:
                reason = f"HTTP {resp.status_code}"
                retry_after = _retry_after_seconds(resp)
            else:  # 4xx other than 429 will not get better by retrying
                raise IngestError(f"HTTP {resp.status_code} from {resp.url}: {resp.text[:200]}")

        if attempt == max_retries:
            raise IngestError(f"giving up on {url} after {max_retries} attempts ({reason})")

        wait = retry_after if retry_after is not None else base_delay * 2 ** (attempt - 1)
        wait = min(wait, max_delay) + random.uniform(0, 0.5)
        LOG.warning("attempt %d/%d failed (%s); retrying in %.1fs", attempt, max_retries, reason, wait)
        time.sleep(wait)
    raise IngestError("unreachable")  # pragma: no cover


# ------------------------------------------------------------------ validation / IO
def validate_usgs(payload: dict) -> list[dict]:
    """Return the feature list; log (but tolerate) schema drift."""
    if payload.get("type") != "FeatureCollection" or not isinstance(payload.get("features"), list):
        raise IngestError("USGS payload is not a GeoJSON FeatureCollection")
    features = payload["features"]
    unknown, missing = set(), 0
    for feat in features:
        props = feat.get("properties") or {}
        unknown |= set(props) - KNOWN_PROPERTIES
        if not feat.get("id") or REQUIRED_PROPERTIES - set(props) or not (feat.get("geometry") or {}).get("coordinates"):
            missing += 1
    if unknown:
        LOG.warning("schema drift: new USGS properties %s (raw JSON is kept intact)", sorted(unknown))
    if missing:
        LOG.warning("%d feature(s) lack id/time/updated/coordinates; they will be rejected at load time", missing)
    return features


def write_json_atomic(path: Path, obj: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    with tmp.open("w", encoding="utf-8") as fh:
        json.dump(obj, fh, ensure_ascii=False)
    os.replace(tmp, path)


def utc_stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


# ------------------------------------------------------------------------ pipeline
def ingest(args: argparse.Namespace) -> int:
    landing = Path(args.landing_zone)
    session = requests.Session()
    session.headers["User-Agent"] = "quake-weather-pipeline/1.0 (student project)"
    stamp = utc_stamp()

    # 1) earthquakes ---------------------------------------------------------
    feed_url = USGS_URL.format(feed=args.feed)
    LOG.info("fetching %s", feed_url)
    try:
        payload = fetch_json(session, feed_url, max_retries=args.max_retries)
        features = validate_usgs(payload)
    except IngestError as exc:
        LOG.error("USGS ingestion failed: %s", exc)
        return 1
    usgs_path = landing / "usgs" / f"usgs_{args.feed}_{stamp}.geojson"
    write_json_atomic(usgs_path, payload)
    LOG.info("saved %d events -> %s", len(features), usgs_path)

    # 2) weather per earthquake ---------------------------------------------
    candidates = [
        f for f in features
        if f.get("id") and (f.get("geometry") or {}).get("coordinates")
        and ((f.get("properties") or {}).get("mag") or 0) >= args.min_magnitude
    ]
    candidates.sort(key=lambda f: (f["properties"].get("mag") or 0), reverse=True)
    candidates = candidates[: args.max_events]

    done = failed = skipped = 0
    for feat in candidates:
        event_id = feat["id"]
        if not args.refresh_weather and any((landing / "weather").glob(f"weather_{event_id}_*.json")):
            skipped += 1
            continue
        lon, lat = feat["geometry"]["coordinates"][:2]
        params = {"latitude": lat, "longitude": lon, "current": CURRENT_VARS, "timezone": "UTC"}
        try:
            weather = fetch_json(session, OPEN_METEO_URL, params, max_retries=args.max_retries)
        except IngestError as exc:
            LOG.error("weather lookup failed for %s: %s", event_id, exc)
            failed += 1
            continue
        record = {
            "event_id": event_id,
            "fetched_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "request": {"latitude": lat, "longitude": lon},
            "response": weather,
        }
        write_json_atomic(landing / "weather" / f"weather_{event_id}_{stamp}.json", record)
        done += 1
        time.sleep(args.delay)  # be polite to the free API

    LOG.info("weather: %d fetched, %d skipped (already have), %d failed", done, skipped, failed)
    return 1 if failed and not done else 0


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--feed", default="2.5_day", help="USGS feed, e.g. 2.5_day, 4.5_week, all_hour")
    p.add_argument("--landing-zone", default="landing_zone", help="output folder")
    p.add_argument("--min-magnitude", type=float, default=0.0, help="only look up weather for events >= this")
    p.add_argument("--max-events", type=int, default=50, help="cap weather lookups per run")
    p.add_argument("--max-retries", type=int, default=5)
    p.add_argument("--delay", type=float, default=0.25, help="seconds between weather calls")
    p.add_argument("--refresh-weather", action="store_true", help="re-fetch weather even if already saved")
    p.add_argument("-v", "--verbose", action="store_true")
    args = p.parse_args(argv)
    if not FEED_PATTERN.match(args.feed):
        p.error("feed must look like 2.5_day, 4.5_week, significant_month, all_hour ...")
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    return ingest(args)


if __name__ == "__main__":
    sys.exit(main())
