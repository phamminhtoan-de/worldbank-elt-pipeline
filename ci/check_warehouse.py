"""Run from the repo root against a fresh, disposable PostgreSQL database."""
import os
from pathlib import Path
import subprocess

import psycopg


def check_rows(actual, expected):
    if actual != expected:
        raise AssertionError(f"Expected {expected!r}, received {actual!r}")


def build(*flags):
    subprocess.run(["dbt", "run", "--profiles-dir", ".", *flags], cwd="dbt_transform", check=True)


def check(conn):
    conn.execute(Path("ci/observations.sql").read_text())
    build()
    check_rows(conn.execute("""
        select value_type, sum_value, avg_value, median_value, min_value, max_value
        from gold.mart_region_income_summary where year = 2012 order by indicator_code
    """).fetchall(), [
        ("currency_usd", 150, 75, 75, 50, 100),
        ("currency_lcu", None, None, None, None, None),
    ])


if __name__ == "__main__":
    if os.environ["TGT_DB_NAME"] != "worldbank_ci":
        raise SystemExit("Use an empty worldbank_ci database")
    with psycopg.connect(
        host=os.environ["TGT_DB_HOST"], port=os.environ["TGT_DB_PORT"],
        user=os.environ["TGT_DB_USER"], password=os.environ["TGT_DB_PASSWORD"],
        dbname="worldbank_ci", autocommit=True,
    ) as connection:
        check(connection)
