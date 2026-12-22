"""DIST-S1 forward-mode submitter job.

Queries for runnable state-configs, enforces ordering per (tile_id, agi, agn),
retrieves baseline granules, and submits RTC-for-DIST download jobs.
"""

import argparse
import json
import sys
from collections import defaultdict
from datetime import datetime, timedelta, UTC
from functools import partial
from itertools import pairwise
from logging import Logger
from pathlib import Path

from dateutil.parser import isoparse
from more_itertools import first

from data_subscriber.dist_s1_utils import localize_dist_burst_db
from data_subscriber.rtc_for_dist.dist_dependency import DistDependency
from data_subscriber.rtc_for_dist.rtc_batch_evaluator import DownloadJobSubmitter
from data_subscriber.rtc_for_dist.rtc_for_dist_catalog import RTCForDistProductCatalog
from dist_s1 import forward_state_config_dao as dao
from opera_commons.logger import get_logger, configure_library_loggers
from rtc_utils import granule_id_to_acquisition_timestamp, granule_id_to_burst_id
from util.conf_util import SettingsConf
from util.ctx_util import JobContext
from util.exec_util import exec_wrapper
from util.job_util import supply_job_id

logger: Logger = None
args: argparse.Namespace = None

settings: dict = None

to_json = partial(json.dumps, indent=2)
"""json.dumps with default params"""

PASS_INTERVAL = timedelta(days=12)
# passes of two different (AGN, satellite) sequences of one tile are at least half an orbit (~49 min) apart
PASS_TOLERANCE = timedelta(minutes=30)

@exec_wrapper
def main():
    global logger
    global args

    parser = create_arg_parser()
    args = parser.parse_args(sys.argv[1:])
    logger = init_opera_pcm_logger()
    logger.info(f"{__file__} invoked with {sys.argv=}")
    logger.info(f"{args=}")

    run()

def run():
    global settings

    logger.info("BEGIN")

    settings = SettingsConf().cfg

    filter_tile_id = args.filter_tile_id

    job_id = supply_job_id()
    logger.info(f"{job_id=}")

    evaluate(filter_tile_id)

    logger.info("END")


def evaluate(filter_tile_id):
    """Main submitter logic."""

    results = {}

    # find all state-config chains with at least 1 pending state-config, then evaluate affected tiles
    submittable_state_configs = [sc["metadata"] for sc in dao.query_submittable_null_state_configs(filter_tile_id)]
    logger.info(f"{len(submittable_state_configs)=}")
    results["state_configs_pending"] = len(submittable_state_configs)

    submittable_tile_ids = {sc["tile_id"] for sc in submittable_state_configs}
    logger.info(f"{len(submittable_tile_ids)=}")
    results["tiles_pending"] = submittable_tile_ids

    # Group by tile_id. sort chronologically by acquisition time
    tile_to_state_configs = defaultdict(list)
    for tile_id in submittable_tile_ids:
        logger.info(f"{tile_id=}")
        tile_state_configs = [sc["metadata"] for sc in dao.query_state_configs_by_tile(tile_id)]
        if any(sc["status"] == "PENDING" for sc in tile_state_configs):
            logger.info(f"Skipping {tile_id}: PENDING")
            continue
        tile_to_state_configs[tile_id].extend(tile_state_configs)
    for t in tile_to_state_configs:
        tile_to_state_configs[t].sort(key=acquisition_ts)

    triggering = settings["DIST_S1_TRIGGERING"]
    satellite_end_dates = {s: isoparse(d) for s, d in triggering.get("SATELLITE_END_DATES", {}).items()}
    coverage_end_dates = {
        s: [(parse_burst_range(r["bursts"]), isoparse(r["end"])) for r in ranges]
        for s, ranges in triggering.get("COVERAGE_END_DATES", {}).items()
    }
    for t in list(tile_to_state_configs.keys()):
        try:
            tile_gapped = is_tile_gapped(t, tile_to_state_configs[t], satellite_end_dates, coverage_end_dates)
        except:
            logger.exception(f"Unreachable Error while performing gap check. Tile will be excluded. tile_id={t}")
            del tile_to_state_configs[t]
            continue
        if tile_gapped:
            del tile_to_state_configs[t]
            results.setdefault("tiles_gapped", []).append(t)
        else:
            logger.debug("No errors while performing gap check.")
    results["tiles_gapless"] = list(tile_to_state_configs.keys())

    # For each group, submit ONLY the oldest (earliest acquired) NULL batch

    tile_to_unique_oldest_state_configs = {}
    for tile_id, state_configs in tile_to_state_configs.items():
        sc = first((sc for sc in state_configs if sc.get("status") == "NULL"), None)
        if not sc:
            logger.info(f"Skipping {tile_id}: no NULL state config found in the chain. Chain is considered complete at this time.")
            if "tiles_null_not" in results:
                results["tiles_null_not"].append(tile_id)
            else:
                results["tiles_null_not"] = [tile_id]
            continue
        tile_to_unique_oldest_state_configs[tile_id] = sc
    results["tiles_null"] = list(tile_to_unique_oldest_state_configs.keys())

    tile_to_filtered_unique_oldest_state_configs = {}
    for tile_id, sc in tile_to_unique_oldest_state_configs.items():
        now = datetime.now(UTC)
        grace_expired = now.isoformat() >= sc["grace_period_expiry"]
        if not grace_expired:
            logger.info(f"Skipping {tile_id}: grace period not expired")
            continue

        if not sc.get("is_usable"):
            logger.info(f"Skipping {tile_id}: is_usable flag not set")
            if "tiles_usable_not" in results:
                results["tiles_usable_not"].append(tile_id)
            else:
                results["tiles_usable_not"] = [tile_id]
            continue
        if not sc.get("is_submittable"):
            logger.info(f"Skipping {tile_id}: is_submittable flag not set")
            if "tiles_submittable_not" in results:
                results["tiles_submittable_not"].append(tile_id)
            else:
                results["tiles_submittable_not"] = [tile_id]
            continue

        tile_to_filtered_unique_oldest_state_configs[tile_id] = sc
    results["tiles_usable_and_submittable"] = list(tile_to_filtered_unique_oldest_state_configs.keys())

    for _, sc in tile_to_filtered_unique_oldest_state_configs.items():
        batch_id = sc["batch_id"]
        agn = sc["agn"]
        aci = sc["aci"]

        tile_id = sc["tile_id"]

        # read DIST-S1 lookup DB
        dist_products, bursts_to_products, product_to_bursts, _ = localize_dist_burst_db()
        dist_dependency = DistDependency(logger, dist_products, bursts_to_products, product_to_bursts, settings, proc_mode="forward")

        # historical and forward state-configs overlap at the seam. never produce a batch twice.
        existing_product = dist_dependency.find_existing_product(batch_id)
        if existing_product is not None:
            dist_s1_product_id = existing_product["_source"]["id"]
            logger.info(f"Skipping {tile_id}: DIST-S1 product already exists for {batch_id}. Marking COMPLETED. {dist_s1_product_id=}")
            dao.update_state_config_fields(batch_id, status="COMPLETED", dist_s1_product_id=dist_s1_product_id)
            results.setdefault("tiles_product_exists", []).append(tile_id)
            continue
        active_job = dist_dependency.find_active_job(batch_id)
        if active_job is not None:
            logger.info(f'Skipping {tile_id}: job already in progress for {batch_id}. {active_job["_source"]["job_id"]=}')
            results.setdefault("tiles_job_active", []).append(tile_id)
            continue

        logger.info(f"Submitting download job for oldest NULL batch in {tile_id}: {batch_id}")
        download_job_submitter = DownloadJobSubmitter(logger=logger, dist_dependency=dist_dependency, es_conn=RTCForDistProductCatalog(logger), settings=settings)
        batch_id_to_current_urls_map = {sc["download_batch_id"]: sc["current_urls"]}
        batch_id_to_baseline_urls_map = {sc["download_batch_id"]: sc["baseline_urls"]}
        download_job_ids = download_job_submitter.submit_download_jobs(
            submittable_batch_id_to_current_urls_map=batch_id_to_current_urls_map,
            batch_id_to_baseline_urls=batch_id_to_baseline_urls_map,
            query_timerange=None
        )  # TODO chrisjrd: test no query timerange as param appears redundant
        download_job_id = first(download_job_ids, None)
        if not download_job_id:
            logger.info(f"Skipping {tile_id}: immediate previous DIST-S1 product not published yet")
            results.setdefault("tiles_prior_missing", []).append(tile_id)
            continue
        logger.info(f"Submitted download job: {download_job_id}")
        if "tile_to_download_job" in results:
            results["tile_to_download_job"][tile_id] = download_job_id
        else:
            results["tile_to_download_job"] = {tile_id: download_job_id}
        dao.update_state_config_fields(batch_id, status="PENDING", download_job_id=download_job_id)

    logger.info(f"{results=}")
    return results


def acquisition_ts(state_config) -> str:
    # an S1C pass and the S1D pass 6 days after it share an aci, so aci cannot order a tile's batches
    return min(granule_id_to_acquisition_timestamp(g) for g in state_config["rtc_granule_ids"])


def is_tile_gapped(tile_id, state_configs, satellite_end_dates, coverage_end_dates) -> bool:
    head = min((sc for sc in state_configs if sc.get("status") == "NULL"), key=acquisition_ts, default=None)
    if head is None:
        return False
    head_acq_ts = isoparse(acquisition_ts(head))
    scs_by_agn_sat = defaultdict(list)
    for sc in state_configs:
        if isoparse(acquisition_ts(sc)) <= head_acq_ts:
            scs_by_agn_sat[(sc["agn"], sc["satellite"])].append(sc)

    for (agn, satellite), scs in scs_by_agn_sat.items():
        scs.sort(key=lambda sc: sc["aci"])
        for a, b in pairwise(scs):
            if b["aci"] - a["aci"] > 1:
                logger.info(f'Skipping tile_id={tile_id}. {agn=} {satellite=} pair disjoint. {a["batch_id"]=}, {b["batch_id"]=}')
                return True

        # the sequence's next pass is missing when it was due before the next batch to submit
        next_pass_due = isoparse(acquisition_ts(scs[-1])) + PASS_INTERVAL
        end = sequence_end(satellite, scs[-1], satellite_end_dates, coverage_end_dates)
        if head_acq_ts > next_pass_due + PASS_TOLERANCE and (end is None or next_pass_due < end):
            logger.info(f'Skipping tile_id={tile_id}. {agn=} {satellite=} next pass overdue. {scs[-1]["batch_id"]=}, {next_pass_due=}, {head["batch_id"]=}')
            return True
    return False


def sequence_end(satellite, state_config, satellite_end_dates, coverage_end_dates) -> datetime | None:
    ends = [satellite_end_dates[satellite]] if satellite in satellite_end_dates else []
    burst_ends = [
        burst_coverage_end(granule_id_to_burst_id(g), coverage_end_dates.get(satellite, []))
        for g in state_config["rtc_granule_ids"]
    ]
    # coverage has ended only once it has ended for every burst of the batch
    if burst_ends and None not in burst_ends:
        ends.append(max(burst_ends))
    return min(ends, default=None)


def burst_coverage_end(burst_id, ranges) -> datetime | None:
    track, burst = _track_and_burst(burst_id)
    return first((end for (t, lo, hi), end in ranges if t == track and lo <= burst <= hi), None)


def parse_burst_range(burst_range: str) -> tuple[int, int, int]:
    """T156-334236..T156-334243 -> (156, 334236, 334243), any subswath"""
    (track, lo), (hi_track, hi) = (_track_and_burst(b) for b in burst_range.split(".."))
    if track != hi_track:
        raise ValueError(f"burst range spans tracks: {burst_range}")
    return track, lo, hi


def _track_and_burst(burst_id) -> tuple[int, int]:
    track, burst = burst_id.split("-")[:2]
    return int(track.removeprefix("T")), int(burst)


def load_job_context() -> dict:
    logger.info("Loading job context")
    jc = JobContext(str(Path("_context.json").absolute()))
    job_context = jc.ctx
    logger.info(f"job_context={to_json(job_context)}")
    return job_context


def init_opera_pcm_logger():
    global logger
    logger = get_logger(log_format_override="%(asctime)s %(levelname)7s %(name)13s:%(filename)19s:%(funcName)22s:%(lineno)3s - %(message)s")
    configure_library_loggers()
    return logger


def create_arg_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--filter-tile-id", help="Perform evaluation for a specific tile. If not specified, default behavior is to perform global state config evaluation.")
    return parser


if __name__ == "__main__":
    main()
