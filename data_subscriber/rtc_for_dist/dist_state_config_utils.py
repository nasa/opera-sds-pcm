"""
A utility module for common operations in the DIST state config evaluation cycle.
"""
from datetime import datetime

from data_subscriber.rtc_for_dist import rtc_dist_state_config_constants as c
from opera_commons.logger import get_logger
from util.common_util import backoff_wrapper
from util.opensearch_helpers import pit_scan

logger = get_logger()

TIME_FMT = '%Y%m%dT%H%M%SZ'


# class RTC:
#     def __init__(
#             self,
#             rtc_id: str,
#             index: str | None,
#             metadata: dict | None
#     ):
#         self.id = rtc_id
#         self.index = index
#
#         self._metadata = metadata
#         self._urls: list[str] = None


def _datetime_to_es_query_timestamp(dt: datetime) -> int:
    return int((dt - datetime(1970, 1, 1)).total_seconds() * 1000)


def refresh_index(es_conn, index_pattern=None):
    """
    Attempt to refresh an ES index/index pattern, defaulting to the MGRS state config GRQ index pattern.

    The refresh call is wrapped in an exponential backoff to reduce transient failures. If failures persist,
    a warning is logged.

    Args:
        es_conn: An ES connection object (HySDS/PCM wrapper, NOT a direct ES/OS client).
        index_pattern: Index name or pattern to refresh.
    """
    if index_pattern is None:
        index_pattern = c.RTC_DATASET_ES_PATTERN

    try:
        logger.info(f'Attempting refresh on {index_pattern}')
        backoff_wrapper(
            es_conn.es.indices.refresh,
            index=index_pattern,
            ignore_unavailable=True,
            allow_no_indices=True,
            expand_wildcards="open",
        )
    except Exception as e:
        logger.warning(f'Failed index refresh: {e}. Newly created documents (<1s) in {index_pattern} may not '
                       f'yet be indexed')

def rtc_burst_id_track_number_and_subswath(burst_id: str) -> tuple[int, int]:
    burst_id = burst_id.upper().replace('_', '-')
    fields = burst_id.split('-')

    return int(fields[0].removeprefix('T')), int(fields[-1].removeprefix('IW'))


def parse_rtc_grq_doc(grq_metadata: dict) -> tuple[str, list[str] | None, set[str]]:
    """
    Extract important fields from an RTC GRQ metadata document.

    Args:
        grq_metadata: GRQ metadata document.

    Returns:
        tuple[str, list[str], set[str]]: A tuple containing:
            - id (str): The RTC granule ID
            - urls (list[str] | None): A list of validated S3 URLs for the DIST-relevant
                                       RTC files, or None if no such URLs are available.
            - polarizations: (set[str]): The set of polarizations in this RTC product
    """
    # TODO


def get_rtc_by_id(es_conn, rtc_id: str, index: str = None) -> tuple[dict, str, list[str], set[str]]:
    """
    TODO
    """
    # TODO


def get_or_update_rtc(
        es_conn,
        burst_id: str,
        acquisition_time: datetime,
        sensor: str,
        *,
        rtc_id: str | None = None,
        index: str | None = None,
) -> tuple[str, str, list[str], set[str]]: # id, index, url list, pol set
    if rtc_id is not None:
        result = backoff_wrapper(
            es_conn.search_by_id,
            id=rtc_id,
            index=index or c.RTC_DATASET_ES_PATTERN,
        )

        if result.get("found", False):
            _, urls, pols = parse_rtc_grq_doc(result['_source']['metadata'])
            if urls:
                return rtc_id, result['_index'], urls, pols

        return get_or_update_rtc(es_conn, burst_id, acquisition_time, sensor)

    body = {
        "query": {
            "bool": {
                "must": [
                    # Dataset must be RTC
                    {"term": {"dataset_type.keyword": "L2_RTC_S1"}},
                    # Either met.Files[*].burst_id in expected OR met.burst_id in expected
                    {"bool": {
                        "should": [
                            {"term": {"metadata.burst_id.keyword": burst_id}},
                            {"term": {"metadata.Files.burst_id.keyword": burst_id}},
                        ],
                        "minimum_should_match": 1
                    }},
                    # Either met.Files[*].acquisition_ts = acquisition_ts OR met.acquisition_ts = acquisition_ts
                    {"bool": {
                        "should": [
                            {"term": {"metadata.acquisition_ts": _datetime_to_es_query_timestamp(acquisition_time)}},
                            {"term": {"metadata.Files.acquisition_ts": _datetime_to_es_query_timestamp(acquisition_time)}},
                        ],
                        "minimum_should_match": 1
                    }},
                    # Either met.Files[*].sensor = sensor OR met.sensor = sensor
                    {"bool": {
                        "should": [
                            {"term": {"metadata.sensor.keyword": sensor}},
                            {"term": {"metadata.Files.sensor.keyword": sensor}},
                        ],
                        "minimum_should_match": 1
                    }},
                ]
            }
        },
        "sort": [
            {
                "@timestamp": {
                    "order": "desc"
                }
            }
        ]
    }

    for hit in pit_scan(es_conn.es, index=c.RTC_DATASET_ES_PATTERN, query=body):
        rtc_id, urls, pols = parse_rtc_grq_doc(hit['_source']['metadata'])
        if urls:
            return rtc_id, hit['_index'], urls, pols

    raise RuntimeError(f'Cannot find RTC for parameters: {burst_id=} {acquisition_time=} {sensor=} {rtc_id=}')

