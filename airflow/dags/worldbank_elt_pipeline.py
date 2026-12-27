import logging
import re
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import BranchPythonOperator
from airflow.sdk import DAG, Param, TaskGroup

try:
    from airflow.sdk import TriggerRule
except ImportError:
    from airflow.utils.trigger_rule import TriggerRule

PROJECT_DIR = "/opt/project"
DBT_DIR = f"{PROJECT_DIR}/dbt_transform"
LOG_DIR = f"{PROJECT_DIR}/logs"
PIPELINE_PYTHON = "/opt/venvs/pipeline/bin/python"
PIPELINE_DBT = "/opt/venvs/pipeline/bin/dbt"

DBT_BASE_FLAGS = (
    f"--project-dir {DBT_DIR} "
    f"--profiles-dir {DBT_DIR} "
    f"--log-path {LOG_DIR}"
)

FR_FLAG = "{% if params.dbt_full_refresh %} --full-refresh{% endif %}"
FRESH_FIRST_TRY_FLAG = "{% if params.fresh and ti.try_number == 1 %} --fresh{% endif %}"


def make_bronze_bash_cmd(*, load_only: bool = False) -> str:
    if load_only:
        return (
            f"cd {PROJECT_DIR} && "
            f'{PIPELINE_PYTHON} main.py --load-only '
            '--data-dir "{{ params.data_dir }}"'
            f"{FRESH_FIRST_TRY_FLAG}"
        )
    return (
        f"cd {PROJECT_DIR} && "
        f'{PIPELINE_PYTHON} main.py '
        '--data-dir "{{ params.data_dir }}" '
        "--max-indicators {{ params.max_indicators }}"
        f"{FRESH_FIRST_TRY_FLAG}"
    )


def dbt_target_flags(task_name: str) -> str:
    return f"{DBT_BASE_FLAGS} --target-path /tmp/dbt_targets/{task_name}"


def make_dbt_model_task(
    model_name: str,
    *,
    is_incremental: bool = False,
    timeout_min: int = 20,
    trigger_rule=TriggerRule.ALL_SUCCESS,
) -> BashOperator:
    extra_flags = FR_FLAG if is_incremental else ""
    return BashOperator(
        task_id=model_name,
        trigger_rule=trigger_rule,
        execution_timeout=timedelta(minutes=timeout_min),
        bash_command=(
            f"{PIPELINE_DBT} run --select {model_name}{extra_flags} "
            f"{dbt_target_flags(model_name)}"
        ),
    )

BRANCH_TASK_MAP = {
    "api_to_bronze": "extract_api_to_bronze",
    "parquet_to_bronze": "load_parquet_to_bronze",
    "skip_bronze": "skip_bronze_noop",
}


SAFE_REL_PATH_RE = re.compile(r"^[A-Za-z0-9_./-]+$")
logger = logging.getLogger("airflow.task")


def validate_relative_data_dir(raw_dir: str) -> str:
    cleaned = (raw_dir or "").strip()
    if (
        not cleaned
        or cleaned.startswith("/")
        or ".." in cleaned.split("/")
        or not SAFE_REL_PATH_RE.match(cleaned)
    ):
        raise ValueError(
            f"Unsafe or invalid data_dir='{raw_dir}'. Must be a safe relative path (e.g. 'data')."
        )
    return cleaned


def notify_task_failure(context: dict) -> None:
    ti = context.get("task_instance")
    dag_run = context.get("dag_run")
    exc = context.get("exception")
    logger.error(
        "AIRFLOW TASK FAILURE | dag=%s | task=%s | run_id=%s | try=%s | error=%s | log_url=%s",
        getattr(ti, "dag_id", "unknown"),
        getattr(ti, "task_id", "unknown"),
        getattr(dag_run, "run_id", "unknown"),
        getattr(ti, "try_number", "unknown"),
        exc,
        getattr(ti, "log_url", "n/a"),
    )


def choose_bronze_branch(**context) -> str:
    params = context["params"]
    mode = params.get("bronze_mode", "api_to_bronze")
    if mode not in BRANCH_TASK_MAP:
        raise ValueError(
            f"Unsupported bronze_mode='{mode}'. Expected one of {sorted(BRANCH_TASK_MAP)}."
        )
    if mode in ("api_to_bronze", "parquet_to_bronze"):
        validate_relative_data_dir(params.get("data_dir", "data"))
    return BRANCH_TASK_MAP[mode]


default_args = {
    "owner": "worldbank_data_eng",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "on_failure_callback": notify_task_failure,
}

with DAG(
    dag_id="worldbank_elt_pipeline",
    description=(
        "World Bank Medallion ELT (Bronze via API / Parquet / Skip) -> "
        "dbt Silver -> Gold Star Schema -> Parallel Gold Marts & DQ Errors -> Tests & Docs"
    ),
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="0 2 * * 0",
    catchup=False,
    max_active_runs=1,
    tags=["worldbank", "elt", "dbt", "medallion"],
    params={
        "bronze_mode": Param(
            default="api_to_bronze",
            type="string",
            enum=["api_to_bronze", "parquet_to_bronze", "skip_bronze"],
            description=(
                "Chọn nguồn tầng Bronze: "
                "'api_to_bronze' (gọi API -> Parquet -> PostgreSQL), "
                "'parquet_to_bronze' (chỉ nạp từ file Parquet sẵn có với --load-only), "
                "hoặc 'skip_bronze' (bỏ qua Bronze, chỉ chạy dbt)."
            ),
        ),
        "data_dir": Param(
            default="data",
            type="string",
            description="Thư mục chứa file Parquet tầng Raw (tương đối với thư mục gốc dự án).",
        ),
        "fresh": Param(
            default=False,
            type="boolean",
            description="Bật --fresh để tạo ingestion run mới thay vì resume checkpoint.",
        ),
        "max_indicators": Param(
            default=500,
            type="integer",
            minimum=0,
            description="Số chỉ số tối đa khi lấy từ API (0 = toàn bộ, chỉ dùng cho api_to_bronze).",
        ),
        "dbt_full_refresh": Param(
            default=False,
            type="boolean",
            description="Truyền --full-refresh cho các model dbt incremental.",
        ),
    },
) as dag:
    precheck_db = BashOperator(
        task_id="precheck_db",
        retries=0,
        execution_timeout=timedelta(minutes=1),
        bash_command=(
            f"cd {PROJECT_DIR} && "
            f"{PIPELINE_PYTHON} - <<'PY'\n"
            "from src.storage.database import open_db_connection\n"
            "with open_db_connection() as conn:\n"
            "    with conn.cursor() as cur:\n"
            "        cur.execute('SELECT 1')\n"
            "print('PostgreSQL WorldBank_DWH connection OK')\n"
            "PY"
        ),
    )

    dbt_deps = BashOperator(
        task_id="dbt_deps",
        execution_timeout=timedelta(minutes=5),
        bash_command=(
            f'if [ ! -d "{DBT_DIR}/dbt_packages/dbt_utils" ] '
            '|| [ "{{ params.dbt_full_refresh }}" = "True" ]; then '
            f"{PIPELINE_DBT} deps {DBT_BASE_FLAGS}; "
            'else echo "dbt_packages/dbt_utils already present; skipping network dbt deps."; fi'
        ),
    )

    branch_bronze_mode = BranchPythonOperator(
        task_id="branch_bronze_mode",
        python_callable=choose_bronze_branch,
    )

    extract_api_to_bronze = BashOperator(
        task_id="extract_api_to_bronze",
        execution_timeout=timedelta(hours=3),
        bash_command=make_bronze_bash_cmd(load_only=False),
    )

    load_parquet_to_bronze = BashOperator(
        task_id="load_parquet_to_bronze",
        execution_timeout=timedelta(minutes=45),
        bash_command=make_bronze_bash_cmd(load_only=True),
    )

    skip_bronze_noop = EmptyOperator(task_id="skip_bronze_noop")

    with TaskGroup(
        group_id="silver_layer",
        tooltip="Silver Layer — Staging & Intermediate (5 bảng)",
    ):
        stg_countries = make_dbt_model_task(
            "stg_worldbank_countries",
            timeout_min=15,
            trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
        )
        stg_meta = make_dbt_model_task(
            "stg_worldbank_indicator_metadata",
            timeout_min=15,
            trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
        )
        stg_values = make_dbt_model_task(
            "stg_worldbank_indicator_values",
            is_incremental=True,
            timeout_min=45,
        )
        int_topics = make_dbt_model_task("int_indicator_topics", timeout_min=15)
        int_completeness = make_dbt_model_task("int_indicator_completeness", timeout_min=35)

        [stg_countries, stg_meta] >> stg_values
        [stg_countries, stg_meta] >> int_completeness
        stg_meta >> int_topics

    with TaskGroup(
        group_id="gold_star_schema",
        tooltip="Gold Core — Star Schema Dimensions, Bridge & Fact (6 bảng)",
    ):
        dim_country = make_dbt_model_task("dim_country", timeout_min=15)
        dim_indicator = make_dbt_model_task("dim_indicator", timeout_min=20)
        dim_year = make_dbt_model_task("dim_year", timeout_min=15)
        dim_topic = make_dbt_model_task("dim_topic", timeout_min=15)
        bridge_topic = make_dbt_model_task("bridge_indicator_topic", timeout_min=15)
        fact_values = make_dbt_model_task(
            "fact_indicator_values",
            is_incremental=True,
            timeout_min=45,
        )

        stg_countries >> dim_country
        [stg_meta, int_topics, int_completeness] >> dim_indicator
        stg_values >> dim_year
        int_topics >> dim_topic
        [dim_indicator, dim_topic] >> bridge_topic
        [stg_values, dim_country, dim_indicator, dim_year] >> fact_values

    with TaskGroup(
        group_id="gold_analytics_marts",
        tooltip="Gold Analytics — Kiểm tra Silver/Gold và 5 bảng phân tích",
    ):
        mart_macro_wide = make_dbt_model_task("mart_country_macro_wide", timeout_min=25)
        mart_growth = make_dbt_model_task(
            "mart_indicator_growth",
            is_incremental=True,
            timeout_min=45,
        )
        mart_region_income = make_dbt_model_task(
            "mart_region_income_summary",
            timeout_min=25,
        )
        mart_cov_ind = make_dbt_model_task(
            "mart_data_coverage_by_indicator",
            timeout_min=20,
        )
        mart_cov_country = make_dbt_model_task(
            "mart_data_coverage_by_country",
            timeout_min=20,
        )

        # Stop stale or withdrawn observations before rebuilding value-based marts.
        observation_check = BashOperator(
            task_id="check_observation_parity",
            retries=0,
            execution_timeout=timedelta(minutes=20),
            bash_command=(
                f"{PIPELINE_DBT} test --select assert_observation_parity "
                f"{dbt_target_flags('check_observation_parity')}"
            ),
        )
        fact_values >> observation_check >> [mart_macro_wide, mart_growth, mart_region_income]
        [dim_indicator, int_completeness] >> mart_cov_ind
        [dim_country, int_completeness] >> mart_cov_country

    with TaskGroup(
        group_id="quality_and_docs",
        tooltip="Error Quarantine, Data Quality Tests & dbt Docs (3 tasks)",
    ):
        dq_errors = make_dbt_model_task(
            "dq_error_logs",
            is_incremental=True,
            timeout_min=30,
        )
        dbt_test = BashOperator(
            task_id="dbt_test",
            execution_timeout=timedelta(minutes=25),
            bash_command=f"{PIPELINE_DBT} test --exclude assert_observation_parity {dbt_target_flags('dbt_test')}",
        )
        dbt_docs_generate = BashOperator(
            task_id="dbt_docs_generate",
            execution_timeout=timedelta(minutes=10),
            bash_command=(
                f"{PIPELINE_DBT} docs generate "
                f"{DBT_BASE_FLAGS} --target-path {DBT_DIR}/target"
            ),
        )

        [fact_values, dim_country, dim_indicator] >> dq_errors
        dq_errors >> observation_check
        [
            bridge_topic,
            fact_values,
            mart_macro_wide,
            mart_growth,
            mart_region_income,
            mart_cov_ind,
            mart_cov_country,
            dq_errors,
        ] >> dbt_test >> dbt_docs_generate

    precheck_db >> dbt_deps >> branch_bronze_mode
    branch_bronze_mode >> [extract_api_to_bronze, load_parquet_to_bronze, skip_bronze_noop]
    for bronze_task in (extract_api_to_bronze, load_parquet_to_bronze, skip_bronze_noop):
        bronze_task >> [stg_countries, stg_meta]
