#!/usr/bin/env python3
"""Serialized forward DISP-NI driver for the dev-e2e smoke test.

Ingests a frame's real GSLCs after its CBDB, in the order the smoke test's plan lists them (written by
cluster_provisioning/dev-e2e-pge-DISP_NI/make_smoke_inputs.py --forward), and waits for each step to be decided
before the next, as real forward operations never overlap: a new GSLC comes every 12 days and the pipeline
takes hours. The steps the historical script runs itself (the leftover dates) are left to it.

Each step is one gslc_catalog_ingest job over the step's dates, which makes an L2_GSLC_NI per GSLC, and each of
those starts the k-cycle evaluator. A step is done when every date has a state config that has reached a
terminal disposition:

    fire            the state config fires a forward job
    fire-boundary   the job also saves a compressed GSLC: later dates use it, so the driver waits for it
                    to be published (this is the serialization point)
    no-fire-*       the evaluator decided against firing (superseded, or a window that stopped filling)

--phase during_walk submits the steps the plan marks "during_walk" and does not wait for them: they are dates
that arrive while the historical walk is still on its k-sets. --phase after_walk first waits for the batch proc
to finish, which means the walker has handed over the leftover dates, then runs the rest.

The pure helpers (step windows, the wait) are what tests/unit/tools/test_run_disp_ni_forward_serial.py covers.
"""

import argparse
import json
import logging
import sys
import time
from datetime import datetime, timedelta
from types import SimpleNamespace

import requests
import urllib3

from tools.run_disp_ni_historical_processing import (FORWARD_JOB_QUEUE, FORWARD_JOB_TYPE, classify_state_config,
                                                     get_state_config_metadata, window_full)

urllib3.disable_warnings()

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
logger = logging.getLogger("disp_ni_forward_serial")

COMPRESSED_GSLC_INDEX = "grq_*_l2_gslc_compressed*"
BATCH_PROC_INDEX = "batch_proc"
DATE_FORMAT = "%Y%m%d"
ISO_FORMAT = "%Y-%m-%dT%H:%M:%SZ"

FIRE = ("fire", "fire-boundary")
NO_FIRE = ("no-fire-superseded", "no-fire-incomplete")


def step_window(dates: list[str]) -> tuple[str, str]:
    """The start and end of the sensing window one ingest job over these YYYYMMDD dates queries: from the start of
    the first date's day to the end of the last date's."""
    first = datetime.strptime(min(dates), DATE_FORMAT)
    last = datetime.strptime(max(dates), DATE_FORMAT)
    return first.strftime(ISO_FORMAT), (last + timedelta(hours=23, minutes=59, seconds=59)).strftime(ISO_FORMAT)


def submit_catalog_ingest(mozart_ip, job_release, queue, frame_id, dates):
    """Submit one gslc_catalog_ingest job over the dates (enable_dedup=false)."""
    start_date, end_date = step_window(dates)
    url = f"https://{mozart_ip}/mozart/api/v0.1/job/submit?enable_dedup=false"
    params = {
        "queue": queue,
        "priority": "0",
        "tags": json.dumps(["e2e-test", "forward-processing", "serial"]),
        "type": f"job-{FORWARD_JOB_TYPE}:{job_release}",
        "params": json.dumps({"frame_ids": str(frame_id), "start_date": start_date, "end_date": end_date,
                              "use_temporal": "true"}),
        "name": f"e2e-gslc_catalog_ingest-fwd-f{frame_id}-{min(dates)}-{max(dates)}",
    }
    response = requests.post(url, data=params, verify=False, timeout=60)
    response.raise_for_status()
    result = response.json()
    if not result.get("success"):
        raise RuntimeError(f"catalog ingest submit failed: {result}")
    return result["result"]


def compressed_gslc_published(es, frame_id, last_date: str) -> bool:
    """Whether the compressed GSLC of the frame that ends on this YYYYMMDD date is in GRQ."""
    day = datetime.strptime(last_date, DATE_FORMAT)
    hits = es.query(index=COMPRESSED_GSLC_INDEX, body={"query": {"bool": {"must": [
        {"term": {"metadata.frame_id": int(frame_id)}},
        {"range": {"metadata.last_date_time": {"gte": day.isoformat(), "lt": (day + timedelta(days=1)).isoformat()}}}
    ]}}, "size": 1})
    return bool(hits)


def wait_for_disposition(es, k, m, frame_id, date, timeout_s, poll_s, settle_s, sleep=time.sleep, clock=time.monotonic):
    """Wait until the date's state config reaches a terminal disposition, robust to the evaluator's lag.

    Returns (disposition, metadata): 'fail-no-state-config' if the evaluator never wrote one.

      - 'pending' (no state config yet): keep waiting up to timeout_s.
      - 'incomplete' with a FULL window: keep waiting (the compressed GSLCs are not locked in yet).
      - 'incomplete' with a window still filling: terminal 'no-fire-incomplete' once it stops changing for settle_s.
    """
    proc = SimpleNamespace(k=k, m=m)
    deadline = clock() + timeout_s
    signature, stable_since = None, None
    while clock() < deadline:
        meta = get_state_config_metadata(es, proc, int(frame_id), date)
        disposition = classify_state_config(meta)
        if disposition in FIRE or disposition == "no-fire-superseded":
            return disposition, meta
        if disposition == "incomplete" and not window_full(meta):
            current = (meta.get("dates_complete"), meta.get("completeness_reason"))
            if current != signature:
                signature, stable_since = current, clock()
            elif clock() - stable_since >= settle_s:
                return "no-fire-incomplete", meta
        sleep(poll_s)

    meta = get_state_config_metadata(es, proc, int(frame_id), date)
    if meta is None:
        return "fail-no-state-config", None
    disposition = classify_state_config(meta)
    return (disposition if disposition in FIRE or disposition == "no-fire-superseded" else "no-fire-incomplete"), meta


def wait_for_step(es, args, dates, sleep=time.sleep, clock=time.monotonic) -> dict:
    """Wait for every date of a step to be decided, and for the compressed GSLC of each that saves one.

    Returns {date: disposition}."""
    dispositions = {}
    for date in sorted(dates):
        disposition, meta = wait_for_disposition(es, args.k, args.m, args.frame_id, date, args.state_config_timeout_secs,
                                                 args.poll_secs, args.settle_secs, sleep=sleep, clock=clock)
        logger.info(f"  frame {args.frame_id} {date}: {disposition}")
        dispositions[date] = disposition
        if disposition == "fail-no-state-config":
            continue

        if disposition == "fire-boundary":
            # Later dates use the compressed GSLC this job writes, so wait for it before the next step
            deadline = clock() + args.job_timeout_secs
            while not compressed_gslc_published(es, args.frame_id, date):
                if clock() >= deadline:
                    logger.error(f"  frame {args.frame_id}: the compressed GSLC of {date} was not published in "
                                 f"{args.job_timeout_secs}s")
                    dispositions[date] = "fail-no-compressed-gslc"
                    break
                sleep(args.poll_secs)
    return dispositions


def batch_proc_finished(es, label) -> bool:
    """Whether the batch proc of this label has disabled itself, which it does once every frame is finished."""
    procs = [hit["_source"] for hit in es.query(index=BATCH_PROC_INDEX, body={"query": {"match_all": {}}, "size": 1000})
             if hit["_source"].get("label") == label]
    return bool(procs) and all(proc.get("enabled") is False for proc in procs)


def driver_steps(plan: dict, frame_id, phase: str) -> list[dict]:
    """The steps of the plan this driver runs for the frame in this phase: its own, not the walker's."""
    return [step for step in plan["frames"][str(frame_id)]["steps"]
            if step["who"] == "driver" and step["phase"] == phase]


def run(args, es) -> int:
    with open(args.plan) as f:
        plan = json.load(f)
    args.k, args.m = plan["k"], plan["m"]

    steps = driver_steps(plan, args.frame_id, args.phase)
    logger.info(f"Frame {args.frame_id}, phase {args.phase}: {len(steps)} ingest steps")

    if args.phase == "after_walk":
        deadline = time.monotonic() + args.walk_timeout_secs
        while not batch_proc_finished(es, plan["label"]):
            if time.monotonic() >= deadline:
                logger.error(f"The batch proc {plan['label']!r} did not finish in {args.walk_timeout_secs}s")
                return 1
            time.sleep(args.poll_secs)

    failed = False
    for step in steps:
        job_id = submit_catalog_ingest(args.mozart_ip, args.job_release, args.queue, args.frame_id, step["dates"])
        logger.info(f"Submitted ingest job {job_id} for frame {args.frame_id}: {step['dates']}")
        if args.phase == "during_walk":
            continue
        dispositions = wait_for_step(es, args, step["dates"])
        failed = failed or any(value.startswith("fail") for value in dispositions.values())

    return 1 if failed else 0


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mozart-ip", required=True)
    parser.add_argument("--job-release", required=True)
    parser.add_argument("--queue", default=FORWARD_JOB_QUEUE)
    parser.add_argument("--plan", required=True, help="the forward plan make_smoke_inputs.py --forward wrote")
    parser.add_argument("--frame-id", type=int, required=True)
    parser.add_argument("--phase", choices=["during_walk", "after_walk"], default="after_walk")
    parser.add_argument("--poll-secs", type=int, default=30)
    parser.add_argument("--settle-secs", type=int, default=1800)
    parser.add_argument("--state-config-timeout-secs", type=int, default=3600)
    parser.add_argument("--job-timeout-secs", type=int, default=7200,
                        help="how long a compressed GSLC may take to be published after its state config fires")
    parser.add_argument("--walk-timeout-secs", type=int, default=86400)
    args = parser.parse_args()

    from opera_commons.es_connection import get_grq_es
    sys.exit(run(args, get_grq_es(logger)))


if __name__ == "__main__":
    main()
