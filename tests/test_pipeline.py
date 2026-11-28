"""End-to-end test on the sample landing zone:  load 3NF -> dedupe -> build star schema."""
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

import ingest  # noqa: E402
import load_raw  # noqa: E402
import transform_star  # noqa: E402

LANDING = str(ROOT / "tests" / "sample_data")


def test_load_dedup_and_star(tmp_path):
    db = str(tmp_path / "quake.db")

    first = load_raw.load_all(db, LANDING)
    conn = sqlite3.connect(db)
    q = lambda sql: conn.execute(sql).fetchone()[0]  # noqa: E731

    # 8 distinct events (ci40000001 appears in both files), 1 bad record rejected
    assert q("SELECT COUNT(*) FROM earthquake") == 8
    assert q("SELECT COUNT(*) FROM rejected_record") == 1
    assert first["usgs"]["updated"] == 1          # the revised Ridgecrest event
    assert first["usgs"]["unchanged"] == 2        # re-delivered, not newer

    # the newer revision won
    mag, status = conn.execute("SELECT magnitude, status FROM earthquake WHERE event_id='ci40000001'").fetchone()
    assert (mag, status) == (4.7, "reviewed")
    assert q("SELECT COUNT(*) FROM weather_observation") == 8

    # 3NF split of "place"
    assert conn.execute(
        "SELECT place_detail, region_name FROM earthquake e JOIN region r USING(region_id) WHERE event_id='ci40000001'"
    ).fetchone() == ("8 km WSW of Ridgecrest", "CA")
    conn.close()

    # idempotent: reloading identical files changes nothing
    second = load_raw.load_all(db, LANDING)
    assert second["usgs"] == {"skipped_file": 2}
    conn = sqlite3.connect(db)
    assert conn.execute("SELECT COUNT(*) FROM earthquake").fetchone()[0] == 8
    conn.close()

    # star schema
    counts = transform_star.build_star(db)
    assert counts["fact_earthquake"] == 8
    conn = sqlite3.connect(db)
    assert conn.execute("SELECT COUNT(*) FROM fact_earthquake WHERE weather_condition_key = -1").fetchone()[0] == 0
    cls = conn.execute(
        "SELECT class_name FROM fact_earthquake f JOIN dim_magnitude_class m USING(mag_class_key) WHERE event_id='us7000synt03'"
    ).fetchone()[0]
    assert cls == "Strong (6-6.9)"
    # re-running the transform does not duplicate rows
    assert transform_star.build_star(db)["fact_earthquake"] == 8
    conn.close()


def test_feed_name_validation():
    assert ingest.FEED_PATTERN.match("2.5_day")
    assert not ingest.FEED_PATTERN.match("../../etc/passwd")


def test_parse_place():
    assert load_raw.parse_place("Kermadec Islands region") == (None, "Kermadec Islands region")
    assert load_raw.parse_place("Southern Sumatra, Indonesia") == ("Southern Sumatra", "Indonesia")
    assert load_raw.parse_place(None) == (None, "Unknown")
