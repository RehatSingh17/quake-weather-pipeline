#!/usr/bin/env python3
"""transform_star.py - build the star schema from the 3NF tables (local SQLite version).

  python src/transform_star.py --db data/quake.db

The Databricks version of the same logic is src/databricks/04_gold_star_schema.py.
"""
from __future__ import annotations

import argparse
import sqlite3
import sys
from pathlib import Path

SQL_DIR = Path(__file__).resolve().parents[1] / "sql"


def build_star(db_path: str) -> dict:
    conn = sqlite3.connect(db_path)
    conn.executescript((SQL_DIR / "create_star_schema.sql").read_text(encoding="utf-8"))
    conn.executescript((SQL_DIR / "transform_star.sql").read_text(encoding="utf-8"))
    conn.commit()
    counts = {
        t: conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
        for t in ("fact_earthquake", "dim_date", "dim_region", "dim_weather_condition", "dim_magnitude_class", "dim_time_of_day")
    }
    conn.close()
    return counts


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", default="data/quake.db")
    args = ap.parse_args(argv)
    for table, n in build_star(args.db).items():
        print(f"{table:24s} {n}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
