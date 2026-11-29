"""Unified World Bank ELT + dbt Transformation Airflow DAG.

Supports 3 Bronze input modes via Airflow Params (`bronze_mode`):
  1. `api_to_bronze`     : Extract World Bank API -> Parquet -> Load PostgreSQL Bronze -> dbt
  2. `parquet_to_bronze` : Load existing local Parquet files (--load-only) -> Bronze -> dbt
  3. `skip_bronze`       : Skip Bronze ingestion and run dbt transformation only
"""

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


def dbt_target_flags(task_name: str) -> str:
    """Return isolated Linux /tmp target path flags to prevent parallel Windows bind-mount locks."""
    return f"{DBT_BASE_FLAGS} --target-path /tmp/dbt_targets/{task_name}"

BRANCH_TASK_MAP = {
    "api_to_bronze": "extract_api_to_bronze",
    "parquet_to_bronze": "load_parquet_to_bronze",
    "skip_bronze": "skip_bronze_noop",
}


SAFE_REL_PATH_RE = re.compile(r"^[A-Za-z0-9_./-]+$")
logger = logging.getLogger("airflow.task")


def validate_relative_data_dir(raw_dir: str) -> str:
    """Validate that `params.data_dir` is a safe relative path without traversal."""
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
    """Emit structured alert log on task failure (ready to hook into Slack/Discord/Email)."""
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
    schedule="0 2 * * 0",  # @weekly - Sunday 02:00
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
        bash_command=(
            f"cd {PROJECT_DIR} && "
            f'{PIPELINE_PYTHON} main.py '
            '--data-dir "{{ params.data_dir }}" '
            "--max-indicators {{ params.max_indicators }}"
            "{% if params.fresh and ti.try_number == 1 %} --fresh{% endif %}"
        ),
    )

    load_parquet_to_bronze = BashOperator(
        task_id="load_parquet_to_bronze",
        execution_timeout=timedelta(minutes=45),
        bash_command=(
            f"cd {PROJECT_DIR} && "
            f'{PIPELINE_PYTHON} main.py --load-only '
            '--data-dir "{{ params.data_dir }}"'
            "{% if params.fresh and ti.try_number == 1 %} --fresh{% endif %}"
        ),
    )

    skip_bronze_noop = EmptyOperator(task_id="skip_bronze_noop")

    with TaskGroup(group_id="dbt_transform") as dbt_transform:
        fr_flag = "{% if params.dbt_full_refresh %} --full-refresh{% endif %}"

        dbt_silver = BashOperator(
            task_id="dbt_silver",
            trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
            execution_timeout=timedelta(minutes=45),
            bash_command=(
                f"{PIPELINE_DBT} run --select tag:silver{fr_flag} "
                f"{dbt_target_flags('dbt_silver')}"
            ),
        )

        dbt_gold_core = BashOperator(
            task_id="dbt_gold_core",
            execution_timeout=timedelta(minutes=20),
            bash_command=(
                f"{PIPELINE_DBT} run --select tag:gold_core{fr_flag} "
                f"{dbt_target_flags('dbt_gold_core')}"
            ),
        )

        # 3 independent downstream branches executed in parallel by LocalExecutor
        dbt_gold_fast = BashOperator(
            task_id="dbt_gold_fast",
            execution_timeout=timedelta(minutes=20),
            bash_command=(
                f"{PIPELINE_DBT} run --select tag:gold_fast --exclude tag:heavy "
                f"{dbt_target_flags('dbt_gold_fast')}"
            ),
        )

        dbt_gold_heavy = BashOperator(
            task_id="dbt_gold_heavy",
            execution_timeout=timedelta(minutes=45),
            bash_command=(
                f"{PIPELINE_DBT} run --select tag:heavy{fr_flag} "
                f"{dbt_target_flags('dbt_gold_heavy')}"
            ),
        )

        dbt_dq_errors = BashOperator(
            task_id="dbt_dq_errors",
            execution_timeout=timedelta(minutes=20),
            bash_command=(
                f"{PIPELINE_DBT} run --select tag:dq_errors{fr_flag} "
                f"{dbt_target_flags('dbt_dq_errors')}"
            ),
        )

        dbt_test = BashOperator(
            task_id="dbt_test",
            execution_timeout=timedelta(minutes=20),
            bash_command=f"{PIPELINE_DBT} test {dbt_target_flags('dbt_test')}",
        )

        dbt_docs_generate = BashOperator(
            task_id="dbt_docs_generate",
            execution_timeout=timedelta(minutes=10),
            bash_command=(
                f"{PIPELINE_DBT} docs generate "
                f"{DBT_BASE_FLAGS} --target-path {DBT_DIR}/target"
            ),
        )

        dbt_silver >> dbt_gold_core >> [dbt_gold_fast, dbt_gold_heavy, dbt_dq_errors]
        [dbt_gold_fast, dbt_gold_heavy, dbt_dq_errors] >> dbt_test >> dbt_docs_generate

    precheck_db >> dbt_deps >> branch_bronze_mode
    branch_bronze_mode >> [extract_api_to_bronze, load_parquet_to_bronze, skip_bronze_noop]
    [extract_api_to_bronze, load_parquet_to_bronze, skip_bronze_noop] >> dbt_silver
