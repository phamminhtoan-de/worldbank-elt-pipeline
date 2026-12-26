from src.reliability.incremental import plan_incremental_tasks

META = ("metadata", "raw_worldbank_indicator_metadata", None, None)
GDP = ("gdp", "raw_worldbank_indicators", None, None)
WATERMARK = {"last_loaded_year": 2024, "api_last_updated": "2025-01-01"}


def test_skip_unchanged_indicator():
    assert plan_incremental_tasks(
        [META, GDP], set(), {"gdp": WATERMARK, "metadata": WATERMARK},
        date_range="1960:2024", current_api_updated="2025-01-01",
    ) == ((), {})
