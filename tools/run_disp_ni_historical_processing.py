#!/usr/bin/env python3

"""Drives DISP-NI historical processing from gslc_query_hist batch procs.

For each enabled gslc_query_hist batch proc in the GRQ batch_proc index, this walks every frame's
sensing dates from the DISP-NI frame database k at a time and submits one gslc_query_hist job per
k-set. A k-set is submitted only once the compressed GSLCs of the k-sets before it (up to m - 1)
are cataloged, because the DISP-NI job for it consumes them; until then the frame's cursor stays
put, and the time it first blocked is recorded in frame_blocked_since so a frame that will never
be unblocked (its previous DISP-NI job failed) is visible in `pcm_batch.py view`.

This is the un-phased walk of run_disp_s1_historical_processing.py: no phases or blackout dates.

The dates left after a frame's last whole k-set (fewer than k) are handed to forward processing, one at
a time, as DISP-S1's forward_NN phase is (DISP_NI_PROCESSING_MODE_ENABLED): the walk submits
gslc_catalog_ingest for the date, which makes the L2_GSLC_NI the k-cycle evaluator turns into a
state config, and moves on only when that state config fires or is superseded. A date is handed over only
once the compressed GSLCs of the k-sets before it are cataloged. A frame with fewer than k dates has no whole
k-set, so all its dates are no_run, as DISP-S1 labels such a frame: nothing is handed over, and the frame
is finished.
"""

import argparse
import json
import logging
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import requests

from opera_commons.es_connection import get_grq_es
from data_subscriber import cslc_utils
from data_subscriber.gslc import gslc_utils
from data_subscriber.gslc.gslc_dependency import GSLCDependency
from util.conf_util import SettingsConf

DATETIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
ES_DATETIME_FORMAT = "%Y-%m-%dT%H:%M:%S"
ES_INDEX = "batch_proc"
JOB_TYPE = "gslc_query_hist"
WINDOW_MARGIN = timedelta(minutes=30)

# Leftover dates are driven one at a time through gslc_catalog_ingest, whose recommended queue every cluster
# deploys (the catalog ingest timer submits to it). "One at a time" is about the cursor: a date is done with
# the walk as soon as its state config reaches a terminal disposition, and firing is terminal. The PGE job it
# triggers is not waited for.
FORWARD_JOB_TYPE = "gslc_catalog_ingest"
FORWARD_JOB_QUEUE = "opera-job_worker-catalog_ingest"
STATE_CONFIG_ES_INDEX_PATTERN = "grq_*_disp_ni-kcycle-state-config*"
SENSING_DATE_FORMAT = "%Y%m%d"

# How long a leftover date may sit in flight before the frame is reported as stalled, and how long a still-filling
# window must stop changing before the date is called terminal (as in run_disp_s1_historical_processing.py)
DEFAULT_FORWARD_STALL_MINS = 240
DEFAULT_FORWARD_SETTLE_MINS = 30

logging.basicConfig(level="INFO",
                    format='%(asctime)s %(levelname)-8s %(message)s',
                    datefmt='%Y-%m-%d %H:%M:%S')
logger = logging.getLogger("DISP-NI-HISTORICAL")

# Set from the cluster's .sds config when run as a script
JOB_RELEASE = None
JOB_SUBMIT_URL = None

# The CMR collection every query job is told to use: DISP_NI.GSLC_COLLECTION in settings.yaml, read once at startup
# (so a change needs a restart of this script), validated if unset. Set when run as a script.
GSLC_COLLECTION = gslc_utils.DEFAULT_GSLC_COLLECTION


@dataclass
class KSetAction:
    """What to do with one frame's k-set this round."""
    submit: bool
    next_position: int
    finished: bool = False
    blocked: bool = False      # waiting on compressed GSLCs of earlier k-sets
    job_name: str = None
    job_spec: str = None
    job_params: dict = field(default_factory=dict)
    tags: list = field(default_factory=list)
    job_queue: str = None      # the batch proc's job_queue unless set
    inflight: dict = None      # leftover date awaiting a disposition, persisted as-is
    clear_inflight: bool = False
    stall_reason: str = ""     # the frame is not progressing and an operator should look


def proc_once(eu, procs, args, frame_db, now=None):
    '''Run one round over every batch proc. Returns False if any job submission failed.'''

    job_success = True
    now = now or datetime.now(timezone.utc).replace(tzinfo=None)
    # Read once per round: each read parses settings.yaml
    leftovers_enabled = gslc_utils.disp_ni_processing_mode_enabled()

    for proc in procs:
        doc_id = proc['_id']
        p = SimpleNamespace(**proc['_source'])

        if p.enabled is False or p.job_type != JOB_TYPE:
            continue

        if "frame_states" not in vars(p):
            p.frame_states = generate_initial_frame_states(p.frames, frame_db)

        last_run_date = datetime.strptime(getattr(p, "last_run_date", "2000-01-01T00:00:00"), ES_DATETIME_FORMAT)
        if last_run_date + timedelta(minutes=p.wait_between_acq_cycles_mins) > now:
            continue

        if not args.dry_run:
            update_batch_proc(eu, doc_id, last_run_date=now.strftime(ES_DATETIME_FORMAT))

        previous_blocked = getattr(p, "frame_blocked_since", None) or {}
        blocked_since = {frame: since for frame, since in previous_blocked.items() if since is not None}

        proc_finished = True
        for frame_key, position in p.frame_states.items():
            frame_key = str(frame_key)
            action = form_job_params(p, int(frame_key), position, eu, frame_db, now=now,
                                     leftovers_enabled=leftovers_enabled)

            if action.blocked:
                blocked_since.setdefault(frame_key, now.strftime(ES_DATETIME_FORMAT))

            if action.submit:
                logger.info(f"Submitting {action.job_spec} for {p.label} frame {frame_key}: {action.job_name}")
                logger.info(action.job_params)

                if not args.dry_run:
                    try:
                        job_id = submit_job(action.job_name, action.job_spec, action.job_params,
                                            action.job_queue or p.job_queue, action.tags)
                    except Exception as e:
                        logger.error(f"Job submission failed for {action.job_name}: {e}")
                        job_success = False
                        proc_finished = False
                        continue

                    logger.info(f"Job submitted successfully. Job ID: {job_id}")
                    blocked_since.pop(frame_key, None)
                    if action.inflight is not None:
                        action.inflight = dict(action.inflight, job_id=job_id)

            proc_finished = proc_finished and action.finished

            if not args.dry_run:
                persist_leftover_state(eu, doc_id, p, frame_key, action)

            if action.next_position != position and not args.dry_run:
                p.frame_states[frame_key] = action.next_position
                update_batch_proc(eu, doc_id, frame_states=p.frame_states)

        if args.dry_run:
            continue

        data_start_date = datetime.strptime(p.data_start_date, ES_DATETIME_FORMAT)
        data_end_date = datetime.strptime(p.data_end_date, ES_DATETIME_FORMAT)
        known_frame_states = {frame: state for frame, state in p.frame_states.items() if int(frame) in frame_db}
        # Progress counts whole k-sets; a cursor on a leftover date is past the last of them
        whole_k_sets_end = {frame: len(frame_db[int(frame)].sensing_datetimes) // p.k * p.k
                            for frame in known_frame_states}
        # Counted from the first k-set the walk acts on, so k-sets skipped as before data_start_date are not
        # reported as processed
        progress_percentage, frame_completion, last_processed_datetimes = \
            cslc_utils.calculate_historical_progress(
                {frame: min(state, whole_k_sets_end[frame]) for frame, state in known_frame_states.items()},
                data_end_date, frame_db, p.k, start_date=data_start_date)
        for frame, state in known_frame_states.items():
            if state > whole_k_sets_end[frame]:
                last_processed_datetimes[str(int(frame))] = frame_db[int(frame)].sensing_datetimes[state - 1]

        # Only whole k-sets count towards progress, so a finished batch proc can have a few dates left over
        if proc_finished:
            progress_percentage = 100

        update_batch_proc(eu, doc_id,
                          frame_blocked_since=with_tombstones(blocked_since, previous_blocked),
                          progress_percentage=progress_percentage,
                          frame_completion_percentages=frame_completion,
                          last_processed_datetimes=last_processed_datetimes)

        if proc_finished:
            logger.info(f"{p.label} Batch Proc completed processing. It is now disabled")
            update_batch_proc(eu, doc_id, enabled=False)

    return job_success


def update_batch_proc(eu, doc_id, **fields):
    '''Merge fields into a batch proc document.'''

    eu.update_document(id=doc_id, body={"doc_as_upsert": True, "doc": fields}, index=ES_INDEX)


def with_tombstones(current, previous):
    '''Return the per-frame map to write so that entries dropped from it actually disappear.

    The document update merges objects instead of replacing them, so a cleared entry is written as null.'''

    return {**{key: None for key in previous if key not in current}, **current}


def form_job_params(p, frame_id, position, eu, frame_db, now=None, leftovers_enabled=False) -> KSetAction:
    '''Decide what to do with the frame's k-set starting at this position.

    With leftovers_enabled (DISP_NI_PROCESSING_MODE_ENABLED), a cursor past the frame's last whole k-set is on one
    of its leftover dates, which are handed to forward processing one at a time.'''

    frame = frame_db.get(frame_id)
    if frame is None:
        logger.error(f"Frame {frame_id} is not in the DISP-NI frame database. Treating it as finished.")
        return KSetAction(submit=False, next_position=position, finished=True)

    sensing_datetimes = frame.sensing_datetimes
    data_start_date = datetime.strptime(p.data_start_date, ES_DATETIME_FORMAT)
    data_end_date = datetime.strptime(p.data_end_date, ES_DATETIME_FORMAT)
    whole_k_sets_end = len(sensing_datetimes) // p.k * p.k

    # k-sets that start before data_start_date are not work for this batch proc. Step past all of them now,
    # judged by their first sensing datetime as the DISP-S1 walk does, rather than one per round. A cursor on a
    # leftover date is past the k-sets, and a leftover is judged on its own date.
    skipped_from = position
    if not leftovers_enabled or position < whole_k_sets_end:
        position = cslc_utils.first_k_set_on_or_after(sensing_datetimes, position, data_start_date, p.k)
        if leftovers_enabled:
            # Past the last k-set the next work is the leftover dates, not the end of the series
            position = min(position, whole_k_sets_end)
    if position != skipped_from:
        logger.info(f"Frame {frame_id}: k-sets at positions {skipped_from} to {position - 1} start before "
                    f"data_start_date {p.data_start_date}; skipping them")

    if position + p.k > len(sensing_datetimes):
        if leftovers_enabled and whole_k_sets_end > 0:
            return plan_leftover_action(p, frame_id, position, frame, eu, frame_db,
                                        now or datetime.now(timezone.utc).replace(tzinfo=None))

        if whole_k_sets_end == 0:
            logger.info(f"Frame {frame_id} has {len(sensing_datetimes)} sensing dates, fewer than k={p.k}, so it has "
                        f"no k-set to process and all its dates are no_run. It has reached the end of historical "
                        f"processing.")
        else:
            logger.info(f"Frame {frame_id} has {len(sensing_datetimes) - position} sensing dates left, fewer than "
                        f"k={p.k}. It has reached the end of historical processing.")
        return KSetAction(submit=False, next_position=position, finished=True)

    s_date = sensing_datetimes[position] - WINDOW_MARGIN
    e_date = sensing_datetimes[position + p.k - 1] + WINDOW_MARGIN

    if e_date > data_end_date + WINDOW_MARGIN:
        return KSetAction(submit=False, next_position=position, finished=True)

    next_position = position + p.k
    # With the leftover dates handed to forward, the frame is not finished until they are done
    finished = (next_position >= len(sensing_datetimes) if leftovers_enabled
                else next_position + p.k > len(sensing_datetimes))

    dependency = GSLCDependency(p.k, p.m, frame_db, logger)
    try:
        satisfied = dependency.compressed_gslc_satisfied(frame_id, position, eu)
    except Exception as e:
        logger.error(f"Error checking compressed GSLCs for frame {frame_id} at position {position}: {e}")
        satisfied = False

    if not satisfied:
        # TODO(OPERA-2673): ICS 2.6.2.1 stops the frame and reports an error when a compressed GSLC will never
        #  be produced, e.g. because its DISP-NI job failed. Detect that once the SCIFLO job name is defined.
        logger.info(f"Compressed GSLCs not satisfied for frame {frame_id} at position {position}. "
                    f"Skipping now but will be retried in the future.")
        log_skipped_dependency_hint(p, frame_id, frame, position, dependency, data_start_date)
        return KSetAction(submit=False, next_position=position, blocked=True)

    return KSetAction(
        submit=True,
        next_position=next_position,
        finished=finished,
        job_name=f"data-subscriber-query-timer-{p.label}_f{frame_id}-{s_date.strftime(ES_DATETIME_FORMAT)}-"
                 f"{e_date.strftime(ES_DATETIME_FORMAT)}",
        job_spec=f"job-{p.job_type}:{JOB_RELEASE}",
        job_params=build_query_job_params(p, frame_id, s_date, e_date, dependency.m_for_position(position)),
        tags=["data-subscriber-query-timer", "historical_processing"],
    )


def log_skipped_dependency_hint(p, frame_id, frame, position, dependency, data_start_date):
    '''Name the likely cause when a frame waits on compressed GSLCs this batch proc will never make.

    The k-sets that make them start before data_start_date, so the walk skips them. Unless an earlier run
    already produced them, the wait does not end.'''

    needed_positions = [position - j * p.k for j in range(1, dependency.m_for_position(position))]
    if any(cslc_utils.skipped_by_start_date(frame.sensing_datetimes[needed], data_start_date)
           for needed in needed_positions):
        logger.warning(
            f"Frame {frame_id} at {frame.sensing_datetimes[position]:%Y-%m-%d} needs compressed GSLCs from k-sets "
            f"that start before data_start_date {p.data_start_date}, which this batch proc skips. They will not "
            f"appear unless an earlier run produced them. Set data_start_date on or before "
            f"{frame.sensing_datetimes[0]:%Y-%m-%dT%H:%M:%S}, or preset the frame's cursor in frame_states to "
            f"continue an earlier run.")


def live_entries(mapping):
    '''Read a per-frame map from the batch proc, dropping entries that were cleared.

    Clearing writes a null rather than removing the key, because the document update merges objects
    instead of replacing them.'''

    return {key: value for key, value in (mapping or {}).items() if value is not None}


def minutes_since(timestamp, now):
    return (now - datetime.strptime(timestamp, ES_DATETIME_FORMAT)).total_seconds() / 60


def get_state_config_metadata(eu, p, frame_id, sensing_date):
    '''The metadata of the batch proc's k and m state config for one frame and sensing date, or None.

    A state config the evaluator wrote under another k or m is not the one the batch proc waits for: the
    evaluator's k and m must match the batch proc's.'''

    body = {"query": {"bool": {"must": [
                {"term": {"metadata.frame_id": frame_id}},
                {"term": {"metadata.sensing_date": int(sensing_date)}},
                {"term": {"metadata.k": p.k}},
                {"term": {"metadata.m": p.m}}]}},
            "size": 1}
    try:
        hits = eu.query(index=STATE_CONFIG_ES_INDEX_PATTERN, body=body)
    except Exception as e:
        logger.warning(f"Could not query the state config for {frame_id=} {sensing_date=}: {e}")
        return None

    if not hits:
        return None

    return hits[0].get("_source", {}).get("metadata", {})


def state_config_fires(meta):
    '''Would the state config fire a forward DISP-NI job?'''

    return bool(meta
                and meta.get("is_complete")
                and meta.get("compressed_gslc_final")
                and not meta.get("superseded_by"))


def classify_state_config(meta):
    '''Disposition of a leftover date from one state config snapshot.

    'fire'/'fire-boundary' mean a job fires (the boundary variant also writes a compressed GSLC),
    'no-fire-superseded' means the evaluator decided against firing, 'incomplete' means the window is
    still resolving, and 'pending' means the evaluator has not written the state config yet.'''

    if not meta:
        return "pending"
    if state_config_fires(meta):
        return "fire-boundary" if meta.get("save_compressed_slc") else "fire"
    if meta.get("superseded_by"):
        return "no-fire-superseded"
    return "incomplete"


def window_full(meta):
    '''True when the window of a state config has all the dates it will ever have.'''

    expected = (meta or {}).get("dates_expected")
    return expected is not None and (meta or {}).get("dates_complete") == expected


def check_forward_disposition(p, eu, frame_id, sensing_date, inflight, now):
    '''Has an in-flight leftover date reached a terminal disposition?

    Returns (disposition, inflight, stall_reason). An empty disposition means the evaluator is still working on
    the date; the walk leaves the cursor where it is and checks again next poll. Ported from
    run_disp_s1_historical_processing.py.'''

    settle_mins = getattr(p, "forward_settle_mins", DEFAULT_FORWARD_SETTLE_MINS)
    stall_mins = getattr(p, "forward_stall_mins", DEFAULT_FORWARD_STALL_MINS)

    meta = get_state_config_metadata(eu, p, frame_id, sensing_date)
    disposition = classify_state_config(meta)

    if disposition in ("fire", "fire-boundary", "no-fire-superseded"):
        return disposition, inflight, ""

    if disposition == "incomplete" and not window_full(meta):
        # A window that is still filling is terminal only once it stops changing: that is a date whose window
        # will never fill, as opposed to one waiting on compressed GSLCs.
        # One string, not [count, reason]: OpenSearch types a new array field from its first element, so a
        # number-then-text list is rejected and the batch proc update fails.
        signature = f"{meta.get('dates_complete')}|{meta.get('completeness_reason')}"
        if inflight.get("signature") != signature:
            inflight = dict(inflight, signature=signature, stable_since=now.strftime(ES_DATETIME_FORMAT))
        elif minutes_since(inflight.get("stable_since", inflight["submitted_at"]), now) >= settle_mins:
            return "no-fire-incomplete", inflight, ""

    stall_reason = ""
    waiting_mins = minutes_since(inflight["submitted_at"], now)
    if waiting_mins >= stall_mins:
        stall_reason = (f"leftover date {sensing_date} has been in flight for {int(waiting_mins)} minutes "
                        f"with disposition '{disposition}' (ingest job {inflight.get('job_id')})")
        logger.warning(f"{frame_id=}: {stall_reason}")

    return "", inflight, stall_reason


def plan_leftover_action(p, frame_id, position, frame, eu, frame_db, now) -> KSetAction:
    '''Plan one leftover date: submit its catalog ingest, or check the one already in flight.

    Leftover dates are driven one at a time and the cursor only advances once the evaluator has decided the
    date's fate, which keeps the k-boundaries from being counted out of order.'''

    sensing_datetimes = frame.sensing_datetimes
    data_start_date = datetime.strptime(p.data_start_date, ES_DATETIME_FORMAT)
    data_end_date = datetime.strptime(p.data_end_date, ES_DATETIME_FORMAT)

    if position >= len(sensing_datetimes):
        return KSetAction(submit=False, next_position=position, finished=True)

    sensing_datetime = sensing_datetimes[position]
    sensing_date = sensing_datetime.strftime(SENSING_DATE_FORMAT)
    inflight = live_entries(getattr(p, "forward_inflight", None)).get(str(frame_id))

    if inflight and inflight.get("position") == position:
        disposition, inflight, stall_reason = check_forward_disposition(p, eu, frame_id, sensing_date, inflight, now)
        if not disposition:
            return KSetAction(submit=False, next_position=position, inflight=inflight, stall_reason=stall_reason)

        logger.info(f"{frame_id=} leftover date {sensing_date} reached disposition '{disposition}'")
        return KSetAction(submit=False, next_position=position + 1, clear_inflight=True,
                          finished=position + 1 >= len(sensing_datetimes))

    if sensing_datetime > data_end_date:
        return KSetAction(submit=False, next_position=position, finished=True)

    # A leftover before the batch proc's start date is not work for this batch proc
    if cslc_utils.skipped_by_start_date(sensing_datetime, data_start_date):
        return KSetAction(submit=False, next_position=position + 1,
                          finished=position + 1 >= len(sensing_datetimes))

    # A leftover continues the compressed GSLC chain of the k-sets before it, so their compressed GSLCs must exist
    # before the evaluator can make anything of it. They are the same for every leftover date: the ones of the k-sets
    # that end where the leftovers begin, not of a k-set starting at this date.
    dependency = GSLCDependency(p.k, p.m, frame_db, logger)
    first_leftover_position = len(sensing_datetimes) // p.k * p.k
    try:
        satisfied = dependency.compressed_gslc_satisfied(frame_id, first_leftover_position, eu)
    except Exception as e:
        logger.error(f"Error checking compressed GSLCs for frame {frame_id} leftover date {sensing_date}: {e}")
        return KSetAction(submit=False, next_position=position, blocked=True)

    if not satisfied:
        logger.info(f"Compressed GSLCs not satisfied for frame {frame_id} leftover date {sensing_date}. "
                    f"Skipping now but will be retried in the future.")
        log_skipped_dependency_hint(p, frame_id, frame, first_leftover_position, dependency, data_start_date)
        return KSetAction(submit=False, next_position=position, blocked=True)

    s_date = sensing_datetime.replace(hour=0, minute=0, second=0)
    e_date = sensing_datetime.replace(hour=23, minute=59, second=59)
    return KSetAction(
        submit=True,
        next_position=position,   # only a terminal disposition advances a leftover date
        job_name=f"gslc_catalog_ingest-{p.label}_f{frame_id}-{sensing_date}",
        job_spec=f"job-{FORWARD_JOB_TYPE}:{JOB_RELEASE}",
        job_params={
            "frame_ids": str(frame_id),
            "start_date": convert_datetime(s_date),
            "end_date": convert_datetime(e_date),
            "use_temporal": "true",
        },
        tags=["gslc-catalog-ingest", "historical_processing", "leftover_forward", f"frame_{frame_id}"],
        job_queue=getattr(p, "forward_job_queue", None) or FORWARD_JOB_QUEUE,
        # Every field of the entry is written, including the ones this date has no value for yet: the document
        # update merges objects, so an omitted field would keep the previous date's value and could settle this
        # one the moment it is first checked
        inflight={"position": position, "sensing_date": sensing_date,
                  "submitted_at": now.strftime(ES_DATETIME_FORMAT),
                  "job_id": None, "signature": None, "stable_since": None})


def persist_leftover_state(eu, doc_id, p, frame_key, action):
    '''Write what the frame's action says about its leftover dates to the batch proc: the date in flight, and
    whether the frame is stalled. Written only when it changed.'''

    updates = {}

    previous_inflight = live_entries(getattr(p, "forward_inflight", None))
    inflight_map = dict(previous_inflight)
    if action.clear_inflight:
        inflight_map.pop(frame_key, None)
    elif action.inflight is not None:
        inflight_map[frame_key] = action.inflight
    if inflight_map != previous_inflight:
        p.forward_inflight = inflight_map
        updates["forward_inflight"] = with_tombstones(inflight_map, previous_inflight)

    previous_stalled = live_entries(getattr(p, "stalled_frames", None))
    stalled = dict(previous_stalled)
    if action.stall_reason:
        stalled[frame_key] = action.stall_reason
    else:
        stalled.pop(frame_key, None)
    if stalled != previous_stalled:
        p.stalled_frames = stalled
        updates["stalled_frames"] = with_tombstones(stalled, previous_stalled)

    if updates:
        update_batch_proc(eu, doc_id, **updates)


def build_query_job_params(p, frame_id, s_date, e_date, m):
    '''Build the parameters of a gslc_query_hist job for one k-set window.'''

    job_params = {
        "gslc_collection": f"--collection-shortname={GSLC_COLLECTION}",
        "start_datetime": f"--start-date={convert_datetime(s_date)}",
        "end_datetime": f"--end-date={convert_datetime(e_date)}",
        "endpoint": "--endpoint=OPS",
        "bounding_box": "",
        "download_job_queue": f"--job-queue={p.download_job_queue}",
        "download_job_release": f"--release-version={JOB_RELEASE}",
        "chunk_size": f"--chunk-size={p.chunk_size}",
        "processing_mode": "--processing-mode=historical",
        "frame_id": f"--frame-id={frame_id}",
        "smoke_run": "",
        "dry_run": "",
        "no_schedule_download": "--no-schedule-download" if getattr(p, "no_schedule_download", False) is True else "",
        "use_temporal": "--use-temporal",
        "k": f"--k={p.k}",
        "m": f"--m={m}",
        "provider": "--provider=ASF",
    }

    if len(getattr(p, "include_regions", "").strip()) > 0:
        job_params["include_regions"] = f"--include-regions={p.include_regions}"

    if len(getattr(p, "exclude_regions", "").strip()) > 0:
        job_params["exclude_regions"] = f"--exclude-regions={p.exclude_regions}"

    return job_params


def submit_job(job_name, job_spec, job_params, queue, tags, priority=0):
    """Submit job to mozart via REST API. Returns the job id."""

    params = {
        "queue": queue,
        "priority": priority,
        "tags": json.dumps(tags),
        "type": job_spec,
        "params": json.dumps(job_params),
        "name": job_name,
    }

    logger.info(f"Job params: {json.dumps(params)}")
    logger.info(f"Job URL: {JOB_SUBMIT_URL}")
    req = requests.post(JOB_SUBMIT_URL, data=params, verify=False)
    logger.info(f"Request code: {req.status_code}")
    logger.info(f"Request text: {req.text}")

    req.raise_for_status()
    result = req.json()

    if result.get("success") is True and "result" in result:
        logger.info(f"submitted job: {job_spec} job_id: {result['result']}")
        return result["result"]

    raise Exception(f"job not submitted successfully: {result}")


def generate_initial_frame_states(frames, frame_db):
    '''Map every frame of the batch proc to position 0 of its sensing dates.

    Frames are a list of frame numbers or inclusive [start, end] ranges.'''

    frame_states = {}

    for frame in cslc_utils.expand_batch_proc_frames(frames):
        if frame not in frame_db:
            logger.warning(f"Frame number {frame} does not exist in the DISP-NI frame database.")
        frame_states[str(frame)] = 0

    return frame_states


def convert_datetime(datetime_obj, strformat=DATETIME_FORMAT):
    """
    Converts from a datetime string to a datetime object or vice versa
    """
    if isinstance(datetime_obj, datetime):
        return datetime_obj.strftime(strformat)
    return datetime.strptime(str(datetime_obj), strformat)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--verbose", dest="verbose", required=False, default=False, action="store_true",
                        help="If true, print out verbose information, mainly INFO logs from elasticsearch module")
    parser.add_argument("--sleep-secs", dest="sleep_secs", help="Sleep between running for a cycle in seconds",
                        required=False, default=60)
    parser.add_argument("--dry-run", dest="dry_run", required=False, default=False, action="store_true",
                        help="If true, log the jobs that would be submitted but submit nothing and write nothing "
                             "to the batch procs")

    args = parser.parse_args()

    eu_logger = logging.getLogger("disp_ni_historical")
    eu_logger.setLevel(logging.INFO)

    # Suppress all logs from elasticsearch except for warnings and errors if not in verbose mode
    if not args.verbose:
        logging.getLogger('elasticsearch').setLevel(logging.WARNING)
        eu_logger.setLevel(logging.WARNING)

    SETTINGS = SettingsConf(file=str(Path("/export/home/hysdsops/.sds/config"))).cfg
    JOB_RELEASE = SETTINGS["STAGING_AREA"]["JOB_RELEASE"]
    JOB_SUBMIT_URL = f"https://{SETTINGS['MOZART_PVT_IP']}/mozart/api/v0.1/job/submit?enable_dedup=false"

    disp_ni_frame_db = gslc_utils.localize_disp_ni_frame_db()
    GSLC_COLLECTION = gslc_utils.gslc_collection()
    eu = get_grq_es(eu_logger)

    while True:
        batch_procs = eu.query(index=ES_INDEX)
        proc_once(eu, batch_procs, args, disp_ni_frame_db)
        time.sleep(int(args.sleep_secs))
