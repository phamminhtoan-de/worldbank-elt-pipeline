from src.reliability.incremental import plan_incremental_tasks

META = ("metadata", "raw_worldbank_indicator_metadata", None, None)
GDP = ("gdp", "raw_worldbank_indicators", None, None)
WATERMARK = {"last_loaded_year": 2024, "api_last_updated": "2025-01-01"}


def test_skip_unchanged_indicator():
    assert plan_incremental_tasks(
        [META, GDP], set(), {"gdp": WATERMARK, "metadata": WATERMARK},
        date_range="1960:2024", current_api_updated="2025-01-01",
    ) == ((), {})


def test_revision_refreshes_metadata_and_bounds_lookback():
    tasks, overrides = plan_incremental_tasks(
        [GDP, META], {"metadata", "gdp"}, {"gdp": WATERMARK},
        date_range="2022:2024", current_api_updated="2025-01-02",
        lookback_years=3, base_load_mode="upsert",
    )
    assert tasks == (META, GDP)
    assert overrides == {"gdp": {"date_range": "2022:2024", "load_mode": "upsert"}}


def test_new_year_without_api_revision():
    tasks, overrides = plan_incremental_tasks(
        [GDP], set(), {"gdp": WATERMARK}, date_range="1960:2025",
        current_api_updated="2025-01-01", lookback_years=3,
    )
    assert tasks == (GDP,)
    assert overrides["gdp"] == {"date_range": "2021:2025", "load_mode": "append"}


def test_resume_finds_moved_checkpoint(tmp_path, monkeypatch):
    # Importing the recovery module initializes the pipeline settings.
    for key, value in {
        "TGT_DB_HOST": "localhost", "TGT_DB_PORT": "5432", "TGT_DB_NAME": "worldbank_ci",
        "TGT_DB_USER": "test", "TGT_DB_PASSWORD": "test", "TGT_DB_SCHEMA": "bronze",
        "WORLD_BANK_API_URL": "https://example.invalid/v2",
    }.items():
        monkeypatch.setenv(key, value)
    from src.reliability.recovery import resolve_checkpoint_parquet_path

    parquet = tmp_path / "partial.parquet"
    parquet.touch()
    assert resolve_checkpoint_parquet_path(
        r"C:\old\data\partial.parquet", tmp_path, "gdp"
    ) == parquet
