"""DIST-S1 forward-mode submitter job.

Queries for runnable state-configs, enforces ordering per (tile_id, agi, agn),
retrieves baseline granules, and submits RTC-for-DIST download jobs.
"""

import argparse
import json
import sys
from collections import defaultdict
from datetime import datetime, UTC
from functools import partial
from itertools import pairwise
from logging import Logger
from pathlib import Path

from more_itertools import first

from data_subscriber.dist_s1_utils import localize_dist_burst_db
from data_subscriber.rtc_for_dist.dist_dependency import DistDependency
from data_subscriber.rtc_for_dist.rtc_batch_evaluator import DownloadJobSubmitter
from data_subscriber.rtc_for_dist.rtc_for_dist_catalog import RTCForDistProductCatalog
from dist_s1 import forward_state_config_dao as dao, gap_finder
from opera_commons.logger import get_logger, configure_library_loggers
from util.conf_util import SettingsConf
from util.ctx_util import JobContext
from util.exec_util import exec_wrapper
from util.job_util import supply_job_id

logger: Logger = None
args: argparse.Namespace = None

settings: dict = None

to_json = partial(json.dumps, indent=2)
"""json.dumps with default params"""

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

    # Group by tile_id. sort chronologically using agi + agn
    tile_to_state_configs = defaultdict(list)
    for tile_id in submittable_tile_ids:
        logger.info(f"{tile_id=}")
        tile_state_configs = [sc["metadata"] for sc in dao.query_state_configs_by_tile(tile_id)]
        if any(sc["status"] == "PENDING" for sc in tile_state_configs):
            logger.info(f"Skipping {tile_id}: PENDING")
            continue
        tile_to_state_configs[tile_id].extend(tile_state_configs)
    for t in tile_to_state_configs:
        tile_to_state_configs[t].sort(key=lambda sc: (sc["aci"], sc["agn"]))

    gap_finder.init_lookup()
    for t in list(tile_to_state_configs.keys()):
        scs = tile_to_state_configs[t]
        scs_pairwise = pairwise(scs)
        for pair in scs_pairwise:
            try:
                if gap_finder.is_pair_disjoint(pair, gap_finder.dist_s1_lookup_tile_to_agns):
                    a, b = pair
                    logger.info(f'Skipping tile_id={t}. pair disjoint. {a["batch_id"]=}, {b["batch_id"]=}')
                    del tile_to_state_configs[t]
                    if "tiles_gapped" in results:
                        results["tiles_gapped"].append(t)
                    else:
                        results["tiles_gapped"] = [t]
                    break
            except:
                logger.exception(f"Unreachable Error while determining if pair is disjoint. Tile will be excluded. {pair=}")
                del tile_to_state_configs[t]
            else:
                logger.debug("No errors while performing gap check.")
    results["tiles_gapless"] = list(tile_to_state_configs.keys())

    # For each group, submit ONLY the oldest (lowest aci) NULL batch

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
