from datetime import datetime
from enum import StrEnum

from data_subscriber.dist_s1_utils import (previous_product_download_batches_from_rtc)
from data_subscriber.es_conn_util import get_document_count, get_document_timestamp_min_max
from dist_s1.forward_state_config_dao import fix_batch_id, to_historical_batch_id
from opera_commons.es_connection import get_grq_es, get_mozart_es
from util.opensearch_helpers import pit_scan

# batch_id looks like this: 32UPD_4_S1A_302; download_batch_id looks like this: p32UPD_4_S1A_a302

GRQ_ES_DIST_S1_INDEX = "grq_*_l3_dist_s1*"
CMR_RTC_CACHE_INDEX = "cmr_rtc_cache" #TODO: We should use wildcard later after we add year and month to the index name
RTC_GRQ_INDEX_PATTERN = 'grq_*_l2_rtc_s1-*'
HISTORICAL_STATE_CONFIG_INDEX_PATTERN = "grq_*_dist_s1-state-config"  # wildcard index so venues without historical state-configs return no hits rather than 404


class RtcCacheSource(StrEnum):
    RTC_CACHE = "cache"
    GRQ = "grq"

INDEX_PATTERN_MAP = {
    RtcCacheSource.RTC_CACHE: CMR_RTC_CACHE_INDEX,
    RtcCacheSource.GRQ: RTC_GRQ_INDEX_PATTERN,
}

FIELD_REF_PREFIX_BY_RTC_CACHE_SOURCE = {
    RtcCacheSource.RTC_CACHE: '',
    RtcCacheSource.GRQ: 'metadata.',
}
"""
Mapping of field reference prefixes by cache source.

GRQ datasets wrap fields in a metadata object.
"""

FILES_FIELD_REF_PREFIX_BY_RTC_CACHE_SOURCE = {
    RtcCacheSource.RTC_CACHE: '',
    RtcCacheSource.GRQ: 'metadata.Files.',
}
"""
Mapping of field reference prefixes by cache source.

GRQ datasets wrap fields in a metadata object.
For File level fields, GRQ datasets will have fields in metadata.File.
For multifile datasets, this is instead in metadata.Files[].
"""


def file_paths_from_prev_product(previous_tile_product):
    """
    Extract the file paths from the previous tile product.
    The FileLocation field is from the local EC2 which has a lot of non-sense. We return just the immedimate folder and file name.
    """
#    file_paths = []
#    `for file in previous_tile_product["_source"]["metadata"]["Files"]:
#        if file["FileName"].endswith(".tif") or file['FileName'].endswith("_BROWSE.png"):
#            file_paths.append(file["FileLocation"].split("/")[-1]+"/"+file["FileName"])
#    return file_paths

    return previous_tile_product["_source"]["metadata"]["product_s3_paths"]


def get_rtc_cache_source(settings):
    if settings.get('DIST_S1', {}).get('USE_RTC_CACHE', False):
        return RtcCacheSource.RTC_CACHE
    else:
        return RtcCacheSource.GRQ


class DistDependency:
    def __init__(self, logger, dist_products, bursts_to_products, product_to_bursts, settings, proc_mode):
        self.logger = logger
        self.proc_mode = proc_mode
        self.mozart_es = get_mozart_es(logger)
        self.grq_es = get_grq_es(logger)
        self.dist_products, self.bursts_to_products, self.product_to_bursts = (
            dist_products, bursts_to_products, product_to_bursts)
        self.settings = settings

        self.min_cmr_rtc_cache_document_count = settings["DIST_S1_TRIGGERING"]["MIN_CMR_RTC_CACHE_DOCUMENT_COUNT"]
        self.warn_cmr_rtc_cache_document_count = settings["DIST_S1_TRIGGERING"]["WARN_CMR_RTC_CACHE_DOCUMENT_COUNT"]
        self.min_cmr_rtc_cache_document_date_range_days = settings["DIST_S1_TRIGGERING"]["MIN_CMR_RTC_CACHE_DOCUMENT_DATE_RANGE_DAYS"]
        self.warn_cmr_rtc_cache_document_date_range_days = settings["DIST_S1_TRIGGERING"]["WARN_CMR_RTC_CACHE_DOCUMENT_DATE_RANGE_DAYS"]
        self.forward_allow_chain_start = settings["DIST_S1_TRIGGERING"].get("FORWARD_ALLOW_CHAIN_START", False)

    def should_wait_previous_run(self, download_batch_id, acquisition_ts):
        """
        Check if the current run should wait for the previous run of this tile to complete. Here are the conditions:

         - The previous run for this tile output does not exist AND
         (
           - Download or SCIFLO job for previous run is in one of the following states: queued, running, offline --OR--
           - Download or SCIFLO job for previous run has failed but the retry count is less than 3.
         )

         return:
            - should_wait: True if we should wait for the previous run to complete, False otherwise
            - previous_tile_product_file_paths: list of file paths for the previous tile product, None if no previous tile product was found
            - previous_tile_job_id: job id for the previous tile job, None if no previous tile job was found
        """


        self.logger.info(f"Checking if we should wait for the previous run for {download_batch_id=} with {acquisition_ts=}")
        previous_tile_product, prev_product_download_batch_id = self.get_previous_tile_product(download_batch_id, acquisition_ts)
        if previous_tile_product is not None:
            file_paths = file_paths_from_prev_product(previous_tile_product)
            self.logger.debug(f"Previous tile product found: {file_paths=}")
            return (
                False,  # should_wait
                file_paths,  # previous_tile_product_file_paths
                None  # previous_tile_job_id
            ) # Previous tile product exists so run with it.

        if prev_product_download_batch_id is None:
            self.logger.info("No previous tile product expected. Run without previous tile product.")
            return (
                False,  # should_wait
                None,  # previous_tile_product_file_paths
                None  # previous_tile_job_id
            )
        
        prev_tile_job = self.find_active_job(prev_product_download_batch_id)
        if prev_tile_job is not None:
            self.logger.info(f"Previous tile job found in state {prev_tile_job['_source']['status']}")
            return (
                True,  # should_wait
                None,  # previous_tile_product_file_paths
                prev_tile_job["_source"]["job_id"]  # previous_tile_job_id
            ) # Wait for the job to complete.

        self.logger.error(f"Immediate previous tile product {prev_product_download_batch_id} not found and no job for it. Will not run without it.")
        return (
            True,  # should_wait
            None,  # previous_tile_product_file_paths
            None  # previous_tile_job_id
        )

    def get_previous_tile_product(self, download_batch_id, acquisition_ts):
        """ Get the previous tile product record from GRQ ES."""

        download_batch_id_split = download_batch_id.split("_")
        tile_id, acquisition_group, _, acquisition_cycle = download_batch_id_split
        tile_id = tile_id.removeprefix("p") # Remove the "p" from the tile_id
        self.logger.info(f"{tile_id=}")
 
        # Consult GRQ cmr_rtc_cache for what the previous product should be
        cache_source = get_rtc_cache_source(self.settings)
        cache_index = INDEX_PATTERN_MAP[cache_source]
        self.logger.info(f"Searching GRQ {cache_index} for what the previous tile product should be for {download_batch_id=} {acquisition_ts=}.")

        # Get all burst ids for this batch_id
        all_burst_ids = set()
        product_ids = self.dist_products[tile_id]
        for product_id in product_ids:
            burst_ids = self.product_to_bursts[product_id]
            all_burst_ids.update(burst_ids)
        all_burst_ids = list(all_burst_ids)
        #print(f"All burst ids: {all_burst_ids}")

        should_query = []
        cache_prefix = FILES_FIELD_REF_PREFIX_BY_RTC_CACHE_SOURCE[cache_source]
        for burst_id in all_burst_ids:
            should_query.append({"match": {f"{cache_prefix}burst_id.keyword": burst_id}})


        # Perform various sanity checks on the cmr_rtc_cache index to make sure it's been populated reasonably
        self.sanity_check_cmr_rtc_cache()

        cache_query = {
            "query": {"bool": {"should": should_query}},
            "_source": False
        }

        self.logger.info(f'RTC cache query [{cache_index=}]: {cache_query}')

        # Query the cmr_rtc_cache index for the previous product
        results = list(pit_scan(self.grq_es.es, index=cache_index, query=cache_query, size=1_000, keep_alive='2m'))

        # No previous tile product was found in GRQ ES and nothing in cmr_rtc_cache for this tile.
        if len(results) == 0:
            return (
                None,  # latest_hit
                None  # prev_product_download_batch_id
            )

        # From the cmr_rtc_cache, we need to find the previous product download batch id
        granule_ids = []
        for hit in results:
            rtc_granule = hit['_id']
            granule_ids.append(rtc_granule)
        
        prev_product_download_batch_ids = previous_product_download_batches_from_rtc(self.bursts_to_products, download_batch_id, acquisition_ts, granule_ids).keys()
        self.logger.info(f'{prev_product_download_batch_ids=}')

        # No previous products were determined from the cmr cache.
        if not prev_product_download_batch_ids:
            return (
                None,  # latest_hit
                None  # prev_product_download_batch_id
            )

        # only the immediate previous batch is an acceptable prior.
        # historical mode looks past its own skipped batches, which never produce a product.
        # forward mode never looks past: it waits on the immediate previous batch.
        walked_batch_ids = [download_batch_id]
        for prev_product_download_batch_id in prev_product_download_batch_ids:
            self.logger.info(f"Searching for previous tile product: {prev_product_download_batch_id} in GRQ products")
            previous_tile_product = self.find_existing_product(prev_product_download_batch_id)
            if previous_tile_product is not None:
                return (
                    previous_tile_product,  # latest_hit | None
                    None  # prev_product_download_batch_id
                )
            if self.proc_mode == "historical" and self.was_skipped_historical(prev_product_download_batch_id):
                self.logger.info(f"Previous batch was skipped in historical mode. Checking the next older batch. {prev_product_download_batch_id=}")
                walked_batch_ids.append(prev_product_download_batch_id)
                continue
            if (self.proc_mode == "historical"
                    and self.chain_contains_start(walked_batch_ids)
                    and self.find_active_job(prev_product_download_batch_id) is None):
                self.logger.info(f"Historical chain starts after {prev_product_download_batch_id=}. No previous product expected.")
                return (
                    None,  # latest_hit
                    None  # prev_product_download_batch_id
                )
            # running forward-mode standalone
            if (self.proc_mode == "forward"
                    and self.forward_allow_chain_start
                    and not self.tile_has_any_product(tile_id)
                    and self.find_active_job(prev_product_download_batch_id) is None):
                self.logger.warning(f"FORWARD_ALLOW_CHAIN_START: {tile_id=} has no DIST-S1 products. Starting forward chain without previous product.")
                return (
                    None,  # latest_hit
                    None  # prev_product_download_batch_id
                )
            self.logger.error(f"Immediate previous DIST_S1 product not found: {prev_product_download_batch_id=}")
            return (
                None,  # latest_hit
                prev_product_download_batch_id  # prev_product_download_batch_id
            )

        self.logger.warning("All previous batches were skipped in historical mode.")
        return (
            None,  # latest_hit
            None  # prev_product_download_batch_id
        )

    def find_existing_product(self, download_batch_id):
        """Find the DIST-S1 product for a batch, whether produced in historical or forward mode."""
        trigger_dataset_ids = [
            to_historical_batch_id(download_batch_id),  # historical mode, e.g. p36TYL_0_S1A_a368
            fix_batch_id(download_batch_id),  # forward mode, e.g. 36TYL_0_S1A_368
        ]
        results = self.grq_es.search(
            index=GRQ_ES_DIST_S1_INDEX,
            body={
                "query": {
                    "bool": {
                        "must": [
                            {"terms": {
                                "metadata.accountability.L3_DIST_S1.trigger_dataset_id.keyword": trigger_dataset_ids}}
                        ]
                    }
                }
            }
        )["hits"]["hits"]
        if not results:
            return None
        if len(results) > 1:
            # Choose the one with the latest acquisition datetime and production datetime (tiebreak)
            self.logger.warning(f"Multiple DIST-S1 products found for {download_batch_id=}. Choosing the one with the latest ID (acquisition datetime + production datetime).")
        return max(results, key=lambda x: x["_source"]["id"])

    def tile_has_any_product(self, tile_id):
        results = self.grq_es.search(
            index=GRQ_ES_DIST_S1_INDEX,
            body={"query": {"term": {"metadata.mgrs_tile_id.keyword": tile_id}}, "size": 1, "_source": False},
        )["hits"]["hits"]
        return bool(results)

    def find_active_job(self, download_batch_id):
        """Find an in-flight download or SCIFLO job for a batch, whether submitted in historical or forward mode."""
        return (self.find_job_download_batch_id(fix_batch_id(download_batch_id))
                or self.find_job_download_batch_id(to_historical_batch_id(download_batch_id)))

    def was_skipped_historical(self, download_batch_id):
        results = self.grq_es.search(
            index=HISTORICAL_STATE_CONFIG_INDEX_PATTERN,
            body={
                "query": {
                    "bool": {
                        "must": [
                            {"term": {"metadata.batch_id": fix_batch_id(download_batch_id)}},
                            {"term": {"metadata.was_skipped": True}},
                        ]
                    }
                },
                "_source": False,
            }
        )["hits"]["hits"]
        return bool(results)

    def chain_contains_start(self, download_batch_ids):
        results = self.grq_es.search(
            index=HISTORICAL_STATE_CONFIG_INDEX_PATTERN,
            body={
                "query": {
                    "bool": {
                        "must": [
                            {"terms": {"metadata.batch_id": [fix_batch_id(b) for b in download_batch_ids]}},
                            {"term": {"metadata.is_first_in_chain": True}},
                        ]
                    }
                },
                "_source": False,
            }
        )["hits"]["hits"]
        return bool(results)

    def sanity_check_cmr_rtc_cache(self):
        """
        Perform sanity check on the cmr_rtc_cache index.
        """
        cache_source = get_rtc_cache_source(self.settings)
        cache_index = INDEX_PATTERN_MAP[cache_source]

        if cache_index == RTC_GRQ_INDEX_PATTERN:
            msg = (' You may want to set DIST_S1.USE_RTC_CACHE to true and populate it with a survey before switching'
                   f' back to GRQ after at least {self.min_cmr_rtc_cache_document_date_range_days} days of RTC '
                   'generation in forward mode.')
        else:
            msg = ''

        # Perform sanity check on the cache to make sure that there are reasonable number of records
        document_count = get_document_count(self.grq_es, cache_index)
        self.logger.info(f"{document_count=}")
        assert document_count > self.min_cmr_rtc_cache_document_count, f"Expected at least {self.min_cmr_rtc_cache_document_count} records in cmr_rtc_cache but found {document_count}. You likely need to run tools/populate_cmr_rtc_cache.py script to populate cmr_rtc_cache in the GRQ ES.{msg}"
        if document_count < self.warn_cmr_rtc_cache_document_count:
            self.logger.warning(f"Expected at least {self.warn_cmr_rtc_cache_document_count} records in cmr_rtc_cache but found {document_count}.{msg}")

        # Get the earliest and latest timestamp for the cmr_rtc_cache index.
        cache_file_field_prefix = FIELD_REF_PREFIX_BY_RTC_CACHE_SOURCE[cache_source]
        acquisition_timestamp_fieldname = f"{cache_file_field_prefix}acquisition_timestamp"
        earliest_timestamp, latest_timestamp = get_document_timestamp_min_max(self.grq_es, cache_index, acquisition_timestamp_fieldname)
        earliest_timestamp = datetime.strptime(earliest_timestamp, "%Y-%m-%dT%H:%M:%S%z") #Timestamps are in string in this format: '2025-05-31T23:59:57+00:00'
        latest_timestamp = datetime.strptime(latest_timestamp, "%Y-%m-%dT%H:%M:%S%z")
        date_range_days = (latest_timestamp - earliest_timestamp).days
        assert date_range_days >= self.min_cmr_rtc_cache_document_date_range_days, f"Expected at least {self.min_cmr_rtc_cache_document_date_range_days} days of data in cmr_rtc_cache but found {date_range_days}. You likely need to run tools/populate_cmr_rtc_cache.py script to populate cmr_rtc_cache in the GRQ ES.{msg}"
        if date_range_days < self.warn_cmr_rtc_cache_document_date_range_days:
            self.logger.warning(f"Expected at least {self.warn_cmr_rtc_cache_document_date_range_days} days of data in cmr_rtc_cache but found {date_range_days}.{msg}")

    
    def find_job_download_batch_id(self, download_batch_id):
        """
        Get the previous tile run SCIFLO or download job.
        """
        sciflo_job_id_prefix = "job-WF-SCIFLO_L3_DIST_S1-batch-" + download_batch_id # e.g. job-WF-SCIFLO_L3_DIST_S1-batch-p11SLT_1_a348
        download_job_id_prefix = "job-WF-rtc_for_dist_download-" + download_batch_id # e.g. job-WF-rtc_for_dist_download-p11SLT_1_a348

        hits = []
        for job_id_prefix in [sciflo_job_id_prefix, download_job_id_prefix]:
            self.logger.info(f"Searching for previous tile job with job_id_prefix: {job_id_prefix}")
            query = {"query": {"bool": {"must": [{"prefix": {"job_id": job_id_prefix}}]}}}
            result = self.mozart_es.search(
                index="job_status*",
                body=query
            )
            hits.extend(result["hits"]["hits"])

        # The may seem overly verbose and redundant but we want the jobs in this order if there are multiple jobs with the same job_id_prefix
        # It's possible that one job had failed and so another was created, etc.
        
        for hit in hits:
            if hit["_source"]["status"] == "job-started":
                return hit
        for hit in hits:
            if hit["_source"]["status"] == "job-queued":
                return hit
        for hit in hits:
            if hit["_source"]["status"] == "job-offline":
                return hit
        for hit in hits:
            if hit["_source"]["status"] == "job-failed":
                if "retry_count" not in hit["_source"] or hit["_source"]["retry_count"] < 3:
                    return hit

        return None

