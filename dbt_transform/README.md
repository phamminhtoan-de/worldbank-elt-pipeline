# World Bank warehouse

## First deployment

Use the database variables from the [project setup](../README.md) and a complete Bronze load. Pause scheduled writes before rebuilding. From this directory run

```sh
dbt deps --profiles-dir .
dbt run --full-refresh --profiles-dir .
dbt test --profiles-dir .
```

In Airflow, use the equivalent trigger `{"bronze_mode":"skip_bronze","dbt_full_refresh":true}`. A rebuild can only apply revisions already present in Bronze. Reingest older API years if the normal lookback missed them.

## Incremental runs

Silver orders observations by ingestion and extraction time. An explicit NULL withdraws an existing observation. An omitted key carries no deletion signal. Fact reconciliation removes keys missing from Silver. Growth recalculates the affected indicator for year Y and years Y+1, Y+5 and Y+10 so ranks, YoY and both CAGRs reflect the correction. Local currency values stay available within countries. Group coverage counts remain meaningful across currencies.

If `check_observation_parity` fails, compare Silver with the fact table before retrying. Clear the failed transformation and its downstream tasks after correcting the input. For a standalone retry, run `dbt run --profiles-dir .` and then `dbt test --profiles-dir .`.

The [CI fixture](../ci/check_warehouse.py) is for an empty disposable database named `worldbank_ci`. It checks removal, rerun, full refresh and restoration for two countries and two currencies.
