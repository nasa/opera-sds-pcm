"""CRUD operations for DISP-NI forward state-configs.

One state-config type, the DISP-NI counterpart of DISP-S1's K-cycle state config (KSC): it tracks, for a frame and a
sensing date, whether the k most recent dates ending with it, the compressed GSLCs and the GUNWs are all in place, and
carries everything the forward DISP-NI job needs. DISP-S1 has a per-date state config too, because a date there waits
for all its bursts; a DISP-NI date is one GSLC, so there is none.

Follows the DISP-S1 pattern (find_state_config / create_state_config_dataset).
"""

import os
import shutil
from datetime import datetime

from data_subscriber.gslc import disp_ni_constants as c
from opera_commons.logger import get_logger
from util.common_util import backoff_wrapper, create_state_config_dataset

logger = get_logger()


def make_state_config_id(frame_id, sensing_date, k, m) -> str:
    """Generate the dataset ID of a forward state config.

    Format: disp_ni-kcycle-k{k}-m{m}-f{frame_id}-{YYYYMMDD}-state-config
    Example: disp_ni-kcycle-k15-m6-f26410-20260108-state-config
    """
    return f"disp_ni-kcycle-k{int(k)}-m{int(m)}-f{frame_id}-{sensing_date}-state-config"


def find_state_config(es_conn, state_config_id: str) -> tuple[dict, str | None]:
    """Query ES for a state-config document by _id.

    Uses search_by_id (which wraps the _search API) rather than get_by_id so it works with index
    aliases / wildcards (grq_*_{type}).

    Returns (metadata, index_name) if found, ({}, None) otherwise.
    """
    existing_document = backoff_wrapper(
        es_conn.search_by_id,
        id=state_config_id,
        index=f"grq_*_{c.DISP_NI_KCYCLE_STATE_CONFIG}*",
        ignore=[404],
    )

    if existing_document.get("found", False):
        return existing_document.get("_source", {}).get("metadata", {}), existing_document.get("_index")

    return {}, None


def query_non_final_state_configs(es_conn, frame_id, k, m, after_sensing_date=None) -> list[dict]:
    """The frame's state configs of this k and m that are not final yet, oldest first.

    A state config is final once its compressed GSLCs are locked in (compressed_gslc_final), at which point its job
    has fired or is about to, and re-evaluating it could fire a second one with different inputs. Superseded state
    configs never fire, so they are left out too.

    Args:
        after_sensing_date: if set, only state configs of later dates, which a late date may have changed.

    Returns a list of ES hits.
    """
    must = [
        {"term": {"dataset_type.keyword": c.DISP_NI_KCYCLE_STATE_CONFIG}},
        {"term": {"metadata.frame_id": frame_id}},
        {"term": {"metadata.k": k}},
        {"term": {"metadata.m": m}},
    ]
    if after_sensing_date:
        must.append({"range": {"metadata.sensing_date": {"gt": after_sensing_date}}})

    body = {
        "query": {"bool": {
            "must": must,
            "must_not": [
                {"term": {"metadata." + c.COMPRESSED_GSLC_FINAL: True}},
                {"exists": {"field": "metadata." + c.SUPERSEDED_BY}},
            ],
        }},
        "size": 1000,
        "sort": [{"metadata.sensing_date": {"order": "asc"}}],
    }

    result = backoff_wrapper(
        es_conn.query,
        body=body,
        index=f"grq_*_{c.DISP_NI_KCYCLE_STATE_CONFIG}*",
    )

    return result if result else []


def create_state_config(frame_id, sensing_date, k, m, window_sensing_dates, window_entries, product_paths,
                        frequency, polarization, compressed_gslc_satisfied, compressed_gslc_ids, bounding_box,
                        save_compressed_slc, start_time, compressed_gslc_detail="", channel_detail="",
                        large_gap=False, superseded_by=None, compressed_gslc_pending=None, db_excluded=False,
                        acquisition_cycle=None):
    """Create a forward state-config dataset on the filesystem.

    HySDS post-processing (publish_datasets_parallel) picks up the {state_config_id}/ directory and indexes it into
    ES. Always re-creates from scratch (no incremental updates). It is published even when incomplete, so progress
    shows in GRQ.

    ``superseded_by`` is a short reason string. When set, ``superseded_at`` is stamped. The
    trigger-SCIFLO_L3_DISP_NI user_rule excludes any state config that has ``superseded_by``; ``is_complete`` keeps
    its structural meaning regardless.

    ``compressed_gslc_pending`` is the list of YYYYMMDD last dates of earlier groups whose compressed GSLC is not
    published yet. Once it is empty, the compressed GSLCs on this state config are locked in
    (``compressed_gslc_final``) and the trigger rule can fire the job.

    Returns (state_config_id, metadata).
    """
    state_config_id = make_state_config_id(frame_id, sensing_date, k, m)

    dates_complete = sum(1 for entry in window_entries if entry.get(c.IS_COMPLETE, False))
    dates_expected = k
    all_dates_complete = dates_complete == dates_expected and len(window_entries) == dates_expected
    channel_ok = not channel_detail

    is_complete = all_dates_complete and compressed_gslc_satisfied and channel_ok
    if is_complete:
        compressed_info = compressed_gslc_detail or f"{len(compressed_gslc_ids)} compressed GSLCs"
        completeness_reason = f"ready: {dates_complete} GSLCs + {compressed_info}"
    elif not all_dates_complete:
        completeness_reason = f"K-window incomplete: {dates_complete}/{dates_expected} GSLCs found"
    else:
        missing_parts = []
        if not compressed_gslc_satisfied:
            missing_parts.append(compressed_gslc_detail or "missing compressed GSLCs")
        if not channel_ok:
            missing_parts.append(channel_detail)
        completeness_reason = (f"incomplete: {dates_complete}/{dates_expected} GSLCs found, "
                               f"{'; '.join(missing_parts)}")

    # large_gap is informational only: it never gates the trigger
    if large_gap:
        completeness_reason = f"{completeness_reason}; large temporal gap in window"

    # Supersession overrides the trigger without touching is_complete
    if superseded_by:
        completeness_reason = f"{completeness_reason}; superseded_by={superseded_by}"

    pending_list = list(compressed_gslc_pending or [])
    compressed_gslc_final = is_complete and not pending_list
    if pending_list:
        completeness_reason = f"{completeness_reason}; awaiting compressed GSLCs at {','.join(pending_list)}"

    metadata = {
        "id": state_config_id,
        c.STATE_CONFIG_TYPE: c.DISP_NI_KCYCLE_STATE_CONFIG,
        c.FRAME_ID: frame_id,
        c.ACQUISITION_CYCLE: acquisition_cycle,
        c.SENSING_DATE: sensing_date,
        c.K: k,
        c.M: m,
        c.WINDOW_SENSING_DATES: sorted(window_sensing_dates),
        c.WINDOW_ENTRIES: window_entries,
        c.DATES_COMPLETE: dates_complete,
        c.DATES_EXPECTED: dates_expected,
        c.ALL_DATES_COMPLETE: all_dates_complete,
        c.PRODUCT_PATHS: product_paths,
        c.FREQUENCY: frequency,
        c.POLARIZATION: polarization,
        c.PROCESSING_MODE: c.PROCESSING_MODE_FORWARD,
        c.COMPRESSED_GSLC_SATISFIED: compressed_gslc_satisfied,
        c.COMPRESSED_GSLC_IDS: compressed_gslc_ids,
        c.BOUNDING_BOX: bounding_box,
        c.SAVE_COMPRESSED_SLC: save_compressed_slc,
        c.DB_EXCLUDED: bool(db_excluded),
        c.LARGE_GAP: bool(large_gap),
        c.COMPRESSED_GSLC_PENDING: pending_list,
        c.COMPRESSED_GSLC_FINAL: compressed_gslc_final,
        c.IS_COMPLETE: is_complete,
        c.COMPLETENESS_REASON: completeness_reason,
    }
    if superseded_by:
        metadata[c.SUPERSEDED_BY] = superseded_by
        metadata[c.SUPERSEDED_AT] = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    # Remove existing dataset dir if present (will be recreated)
    if os.path.isdir(state_config_id):
        shutil.rmtree(state_config_id)

    logger.info(f"Creating state config: {state_config_id} "
                f"(dates: {dates_complete}/{dates_expected}, "
                f"compressed_gslc_satisfied: {compressed_gslc_satisfied}, is_complete: {is_complete})")

    create_state_config_dataset(
        dataset_name=state_config_id,
        metadata=metadata,
        start_time=start_time,
        dataset_type=c.DISP_NI_KCYCLE_STATE_CONFIG,
    )

    return state_config_id, metadata
