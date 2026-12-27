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


def revision(conn, value, run_id):
    conn.execute("""
        insert into bronze.raw_worldbank_indicators
        select indicator_code, country_iso3, country_iso2, country_name, year, %s::float, "decimal",
               source_id, last_updated, %s, now(), now()
        from bronze.raw_worldbank_indicators
        where country_iso3 = 'VNM' and year = 2012 and ingestion_run_id = 'a'
    """, (value, run_id))


def warehouse_rows(conn):
    return [
        conn.execute(f"select * from {relation} order by {keys}").fetchall()
        for relation, keys in (
            ("silver.stg_worldbank_indicator_values", "country_iso3, indicator_code, year"),
            ("gold.fact_indicator_values", "fact_key"),
            ("gold.mart_region_income_summary", "region_id, income_level_id, indicator_code, year"),
        )
    ] + [growth(conn)]


def growth(conn):
    return conn.execute("""
        select * from gold.mart_indicator_growth
        order by indicator_code, country_iso3, year
    """).fetchall()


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
    revision(conn, None, "withdrawn")
    build()
    check_rows(conn.execute("""
        select year, yoy_pct_change, cagr_5y is not null, cagr_10y
        from gold.mart_indicator_growth
        where country_iso3 = 'VNM' and value_type = 'currency_usd' order by year
    """).fetchall(), [(year, None, year == 2022, None) for year in (2013, 2017, 2022)])
    check_rows(conn.execute("""
        select country_rank_in_year from gold.mart_indicator_growth
        where country_iso3 = 'PHL' and year = 2012 order by indicator_code
    """).fetchall(), [(1,), (None,)])
    incremental = warehouse_rows(conn)
    build()
    check_rows(warehouse_rows(conn), incremental)
    build("--full-refresh")
    check_rows(warehouse_rows(conn), incremental)
    revision(conn, 105, "restored")
    build()
    check_rows(conn.execute("""
        select prev_year_value from gold.mart_indicator_growth
        where country_iso3 = 'VNM' and year = 2013
    """).fetchall(), [(105,), (105,)])
    subprocess.run(["dbt", "test", "--profiles-dir", "."], cwd="dbt_transform", check=True)


if __name__ == "__main__":
    if os.environ["TGT_DB_NAME"] != "worldbank_ci":
        raise SystemExit("Use an empty worldbank_ci database")
    with psycopg.connect(
        host=os.environ["TGT_DB_HOST"], port=os.environ["TGT_DB_PORT"],
        user=os.environ["TGT_DB_USER"], password=os.environ["TGT_DB_PASSWORD"],
        dbname="worldbank_ci", autocommit=True,
    ) as connection:
        check(connection)
