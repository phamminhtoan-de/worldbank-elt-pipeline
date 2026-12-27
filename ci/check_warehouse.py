"""Run from the repo root against a fresh, disposable PostgreSQL database."""
import os
from pathlib import Path
import subprocess

import psycopg

DB_CONNECT_TIMEOUT_SECONDS = 15
DBT_CMD_TIMEOUT_SECONDS = 300
REQUIRED_ENV_VARS = (
    "TGT_DB_HOST",
    "TGT_DB_PORT",
    "TGT_DB_USER",
    "TGT_DB_PASSWORD",
    "TGT_DB_NAME",
)


def check_rows(actual, expected, label):
    if actual != expected:
        raise AssertionError(f"[{label}] Expected {expected!r}, received {actual!r}")


def run_dbt_models(*flags):
    subprocess.run(
        ["dbt", "run", "--profiles-dir", ".", *flags],
        cwd="dbt_transform",
        check=True,
        timeout=DBT_CMD_TIMEOUT_SECONDS,
    )


def insert_observation_revision(conn, value, run_id):
    conn.execute("""
        insert into bronze.raw_worldbank_indicators
        select indicator_code, country_iso3, country_iso2, country_name, year, %s::float, "decimal",
               source_id, last_updated, %s, now(), now()
        from bronze.raw_worldbank_indicators
        where country_iso3 = 'VNM' and year = 2012 and ingestion_run_id = 'a'
    """, (value, run_id))


def fetch_growth_rows(conn):
    return conn.execute("""
        select * from gold.mart_indicator_growth
        order by indicator_code, country_iso3, year
    """).fetchall()


def fetch_warehouse_snapshot(conn):
    snapshot = {
        relation: conn.execute(f"select * from {relation} order by {keys}").fetchall()
        for relation, keys in (
            ("silver.stg_worldbank_indicator_values", "country_iso3, indicator_code, year"),
            ("gold.fact_indicator_values", "fact_key"),
            ("gold.mart_region_income_summary", "region_id, income_level_id, indicator_code, year"),
        )
    }
    snapshot["gold.mart_indicator_growth"] = fetch_growth_rows(conn)
    return snapshot


def assert_warehouse_snapshot_equal(actual, expected, phase):
    for relation, expected_rows in expected.items():
        check_rows(actual[relation], expected_rows, f"{phase}:{relation}")


def run_warehouse_regression(conn):
    print("[ci] Phase 1: Loading fixture and running initial dbt build")
    conn.execute(Path("ci/observations.sql").read_text(encoding="utf-8"))
    run_dbt_models()

    print("[ci] Phase 2: Verifying currency_usd vs currency_lcu summary")
    check_rows(
        conn.execute("""
            select value_type, sum_value, avg_value, median_value, min_value, max_value
            from gold.mart_region_income_summary where year = 2012 order by indicator_code
        """).fetchall(),
        [
            ("currency_usd", 150, 75, 75, 50, 100),
            ("currency_lcu", None, None, None, None, None),
        ],
        "initial_summary:gold.mart_region_income_summary",
    )

    print("[ci] Phase 3: Withdrawing VNM 2012 and verifying growth and rank updates")
    insert_observation_revision(conn, None, "withdrawn")
    run_dbt_models()
    check_rows(
        conn.execute("""
            select year, yoy_pct_change, cagr_5y is not null, cagr_10y
            from gold.mart_indicator_growth
            where country_iso3 = 'VNM' and value_type = 'currency_usd' order by year
        """).fetchall(),
        [(year, None, year == 2022, None) for year in (2013, 2017, 2022)],
        "withdrawn_growth:VNM_currency_usd",
    )
    check_rows(
        conn.execute("""
            select country_rank_in_year from gold.mart_indicator_growth
            where country_iso3 = 'PHL' and year = 2012 order by indicator_code
        """).fetchall(),
        [(1,), (None,)],
        "withdrawn_rank:PHL_2012",
    )

    print("[ci] Phase 4: Verifying idempotent incremental rerun")
    incremental = fetch_warehouse_snapshot(conn)
    run_dbt_models()
    assert_warehouse_snapshot_equal(fetch_warehouse_snapshot(conn), incremental, "incremental_rerun")

    print("[ci] Phase 5: Verifying --full-refresh parity")
    run_dbt_models("--full-refresh")
    assert_warehouse_snapshot_equal(fetch_warehouse_snapshot(conn), incremental, "full_refresh")

    print("[ci] Phase 6: Restoring VNM 2012 to 105 and verifying growth recovery")
    insert_observation_revision(conn, 105, "restored")
    run_dbt_models()
    check_rows(
        conn.execute("""
            select prev_year_value from gold.mart_indicator_growth
            where country_iso3 = 'VNM' and year = 2013
        """).fetchall(),
        [(105,), (105,)],
        "restored_growth:VNM_2013_prev_year_value",
    )

    print("[ci] Phase 7: Running dbt test")
    subprocess.run(
        ["dbt", "test", "--profiles-dir", "."],
        cwd="dbt_transform",
        check=True,
        timeout=DBT_CMD_TIMEOUT_SECONDS,
    )


def get_required_env_config(environ=None):
    env = os.environ if environ is None else environ
    missing = [name for name in REQUIRED_ENV_VARS if not env.get(name, "").strip()]
    if missing:
        raise SystemExit(f"Missing required environment variable(s): {', '.join(missing)}")
    if env["TGT_DB_NAME"] != "worldbank_ci":
        raise SystemExit("Use an empty worldbank_ci database")
    return {name: env[name] for name in REQUIRED_ENV_VARS}


if __name__ == "__main__":
    config = get_required_env_config()
    with psycopg.connect(
        host=config["TGT_DB_HOST"],
        port=config["TGT_DB_PORT"],
        user=config["TGT_DB_USER"],
        password=config["TGT_DB_PASSWORD"],
        dbname="worldbank_ci",
        connect_timeout=DB_CONNECT_TIMEOUT_SECONDS,
        autocommit=True,
    ) as connection:
        run_warehouse_regression(connection)
