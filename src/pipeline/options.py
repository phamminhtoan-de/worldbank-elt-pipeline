from pathlib import Path
from types import SimpleNamespace

from src.config.settings import VALID_LOAD_MODES, settings
from src.extract.parser import parse_date_range


def resolve_pipeline_options(
    *,
    data_dir=None,
    load_mode=None,
    schema=None,
    state_schema=None,
    chunk_size=None,
    auto_resume=None,
    fresh=None,
    run_id=None,
    cfg=None,
):
    active_settings = cfg or settings
    effective_mode = (load_mode or active_settings.elt_load_mode).lower()
    if effective_mode not in VALID_LOAD_MODES:
        raise ValueError(
            f"load_mode không hợp lệ: '{effective_mode}'. Chỉ chấp nhận {sorted(VALID_LOAD_MODES)}."
        )

    effective_fresh = active_settings.elt_fresh if fresh is None else fresh
    effective_auto_resume = (
        (False if effective_fresh else active_settings.elt_auto_resume)
        if auto_resume is None
        else auto_resume
    )
    _, config_end_year = parse_date_range(active_settings.world_bank_date_range)

    return SimpleNamespace(
        active_settings=active_settings,
        base_data_dir=Path(data_dir) if data_dir is not None else active_settings.raw_data_dir,
        effective_mode=effective_mode,
        target_schema=schema or active_settings.tgt_db_schema,
        effective_state_schema=state_schema or active_settings.state_db_schema,
        effective_chunk_size=chunk_size if chunk_size is not None else active_settings.elt_chunk_size,
        effective_fresh=effective_fresh,
        effective_auto_resume=effective_auto_resume,
        effective_run_id=run_id if run_id is not None else active_settings.elt_run_id,
        config_end_year=config_end_year,
    )
