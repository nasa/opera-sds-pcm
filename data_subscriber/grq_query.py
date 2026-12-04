import json
import re
from collections import namedtuple
from datetime import datetime
from functools import cache
from urllib.parse import urlparse

import boto3
import requests
from opensearchpy import OpenSearch

from data_subscriber.cmr import ProductType, COLLECTION_TO_PRODUCT_TYPE_MAP, _filter_granules, PGEProduct, Collection
from data_subscriber.rtc import mgrs_bursts_collection_db_client as mbc_client
from opera_commons.es_connection import get_grq_es
from opera_commons.logger import get_logger
from util.opensearch_helpers import pit_scan
from rtc_utils import rtc_granule_regex

logger = get_logger()


DateTimeRange = namedtuple("DateTimeRange", ["start_date", "end_date"])

GLOBAL_BBOX = "-180,-90,180,90"
SUPPORTED_PRODUCT_TYPES = {
    ProductType.RTC,
    ProductType.CSLC
}


async def async_query_grq(args, index_pattern, settings, timerange: DateTimeRange, now: datetime, verbose=True) -> list:
    if index_pattern is None:
        raise ValueError("index_pattern cannot be None")

    logger.info(f'Querying GRQ index {index_pattern}')

    es_conn: OpenSearch = get_grq_es().es

    query = _build_grq_query(args, timerange)
    logger.info(f'GRQ query: {json.dumps(query)}')

    granules = [
        _grq_doc_to_granule(doc, args.collection)
        for doc in pit_scan(es_conn, index=index_pattern, query=query, size=1_000, keep_alive="2m")
        if not _is_cache_doc(doc)
    ]

    for granule in granules:
        granule["filtered_urls"] = _filter_granules(granule, args)

    logger.info(f'Query complete. Found {len(granules):,} granule(s)')

    return granules


def _is_cache_doc(doc):
    return doc['_source'].get('is_cached', False)


def _grq_doc_to_granule(doc: dict, collection: Collection) -> dict:
    doc = doc['_source']

    location = doc.get('location')

    if location:
        if location['type'].lower() == 'polygon':
            bbox = [
                {"lat": lat, "lon": lon} for lon, lat in location['coordinates'][0]
            ]
        elif location['type'].lower() == 'multipolygon':
            bbox = [
                {"lat": lat, "lon": lon} for lon, lat in location['coordinates'][0][0]
            ]
        else:
            raise ValueError(f'Unexpected geometry type: {location["type"]}')
    else:
        bbox = None

    urls = _select_urls_list(doc['metadata']['product_s3_paths'], doc.get('archive_product_urls'))

    granule_doc = {
        "granule_id": f'{doc["id"]}',
        "revision_id": 0,
        "provider": 'OPERA-SDS',
        "production_datetime": doc['creation_timestamp'],
        "provider_date": doc['creation_timestamp'],
        "temporal_extent_beginning_datetime": doc['metadata']['acquisition_ts'],
        "revision_date": doc['creation_timestamp'],
        "short_name": doc['metadata']['CollectionName'],
        "bounding_box": bbox,
        "related_urls": urls,
        "identifier": None
    }

    if collection == Collection.RTC_S1_V1:
        granule_doc['polarization'] = _normalize_polarizations(
            doc['metadata'].get('polarizations'), urls, granule_doc['granule_id']
        )

    return granule_doc


_POLARIZATION_SEPARATORS = re.compile(r'[+,/\s]+')
_POLARIZATION_FROM_URL = re.compile(r'_(HH|HV|VH|VV)\.tif$', re.IGNORECASE)


def _normalize_polarizations(value, urls: list, granule_id: str) -> list:
    """
    Normalize a GRQ doc's metadata.polarizations to a list of upper-case strings, matching the shape of CMR's
    POLARIZATION Values (e.g. ["VV", "VH"]).

    Accepts a list, or a string such as "VV" (as written by the GRQ backfill tool for single-pol granules) or
    "VV+VH". If the field is missing (RTC docs indexed before PCM 6.0.6), polarizations are derived from the
    granule's file names, falling back to an empty list.
    """
    if isinstance(value, str):
        polarizations = [token.upper() for token in _POLARIZATION_SEPARATORS.split(value) if token]
    elif isinstance(value, (list, tuple)):
        polarizations = [str(token).strip().upper() for token in value if str(token).strip()]
    else:
        polarizations = []

    if not polarizations:
        for url in urls or []:
            match = _POLARIZATION_FROM_URL.search(url)
            if match and match.group(1).upper() not in polarizations:
                polarizations.append(match.group(1).upper())

    if not polarizations:
        logger.warning(f'No polarizations found in GRQ metadata or file names for granule {granule_id}')

    return polarizations


def _select_urls_list(local_urls: list, archive_urls: list) -> list:
    if not archive_urls:
        return local_urls

    archive_urls_by_type = {
        'http': [],
        's3': []
    }

    for url in archive_urls:
        parsed_url = urlparse(url)

        if parsed_url.scheme in {'http', 'https'}:
            archive_urls_by_type['http'].append(url)
        elif parsed_url.scheme == 's3':
            archive_urls_by_type['s3'].append(url)
        else:
            raise ValueError(f'Unsupported URL scheme: {parsed_url.scheme}')

    if len(archive_urls_by_type['s3']) > 0:
        try:
            s3 = _get_s3_client()
            sample_url = urlparse(archive_urls_by_type['s3'][0])

            s3.head_object(Bucket=sample_url.netloc, Key=sample_url.path)

            return archive_urls
        except Exception as e:
            logger.debug(f'Could not access provided S3 archive URLs: {e}')

    if len(archive_urls_by_type['http']) > 0:
        try:
            requests.head(archive_urls_by_type['http'][0]).raise_for_status()
            return archive_urls
        except Exception as e:
            logger.warning(f'Could not access provided HTTP archive URLs: {e}')

    return local_urls


@cache
def _get_s3_client():
    session = boto3.Session()
    return session.client('s3')


def _datetime_to_es_query_timestamp(dt: datetime) -> int:
    return int((dt - datetime(1970, 1, 1)).total_seconds() * 1000)


def _build_grq_query(args, timerange: DateTimeRange) -> dict:
    if COLLECTION_TO_PRODUCT_TYPE_MAP[args.collection] not in SUPPORTED_PRODUCT_TYPES:
        raise ValueError(f'Collection {args.collection} is not supported for GRQ querying')

    query = {
        "query": {
            "bool": {}
        }
    }

    must = []
    should = []

    # Assert that timerange looks like this: 2016-08-22T23:00:00Z
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", timerange.start_date)
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", timerange.end_date)

    start_date = datetime.strptime(timerange.start_date, "%Y-%m-%dT%H:%M:%SZ")
    end_date = datetime.strptime(timerange.end_date, "%Y-%m-%dT%H:%M:%SZ")

    if args.use_temporal:
        must.append({
            "bool": {
                "should": [
                    {
                        "range": {
                            "metadata.acquisition_ts": {
                                "gte": _datetime_to_es_query_timestamp(start_date),
                                "lte": _datetime_to_es_query_timestamp(end_date)
                            }
                        }
                    },
                    {
                        "range": {
                            "metadata.Files.acquisition_ts": {
                                "gte": _datetime_to_es_query_timestamp(start_date),
                                "lte": _datetime_to_es_query_timestamp(end_date)
                            }
                        }
                    },
                ],
                "minimum_should_match": 1
            }
        })
    else:
        # TODO: Should I use @timestamp instead?
        must.append({
            "range": {
                "creation_timestamp": {
                    "gte": _datetime_to_es_query_timestamp(start_date),
                    "lte": _datetime_to_es_query_timestamp(end_date)
                }
            }
        })

    if args.native_id is not None and not (hasattr(args, 'native_id_patterns') and args.native_id_patterns):
        if COLLECTION_TO_PRODUCT_TYPE_MAP[args.collection] == ProductType.RTC and args.product != PGEProduct.DIST_1:
            mgrs = mbc_client.cached_load_mgrs_burst_db(filter_land=True)
            # extract burst ID from the native-ID, and find the 1-2 relevant MGRS burst sets containing that burst ID.
            match_native_id = re.match(rtc_granule_regex, args.native_id)
            burst_id = mbc_client.product_burst_id_to_mapping_burst_id(match_native_id.group("burst_id"))
            native_ids = mbc_client.get_reduced_rtc_native_id_patterns(mgrs[mgrs["bursts"].str.contains(burst_id)])

            if not native_ids:
                raise ValueError(f"The supplied {args.native_id=} is not associated with "
                                 f"any land-based MGRS tile collection.")

            for native_id in native_ids:
                should.append({
                    "wildcard": {
                        "id.keyword": native_id
                    }
                })
        elif isinstance(args.native_id, list) or '&native-id[]=' in args.native_id:
            if isinstance(args.native_id, list):
                native_ids = args.native_id
            else:
                native_ids = [args.native_id]

            parsed_native_ids = []

            for native_id in native_ids:
                if '&native-id[]=' in native_id:
                    for _id in native_id.split('&native-id[]='):
                        parsed_native_ids.append(_id)
                else:
                    parsed_native_ids.append(native_id)

            for native_id in parsed_native_ids:
                should.append({
                    "wildcard": {
                        "id.keyword": native_id
                    }
                })
        else:
            if '*' in args.native_id or '?' in args.native_id:
                must.append({
                    "wildcard": {
                        "id.keyword": args.native_id
                    }
                })
            else:
                must.append({
                    "term": {
                        "id.keyword": args.native_id
                    }
                })
    elif hasattr(args, 'native_id_patterns') and args.native_id_patterns:
        for pattern in args.native_id_patterns:
            should.append({
                "wildcard": {
                    "id.keyword": pattern
                }
            })

    if args.bbox != GLOBAL_BBOX:
        min_lon, min_lat, max_lon, max_lat = (float(c) for c in args.bbox.split(','))

        llc = [min_lon, min_lat]
        lrc = [min_lon, max_lat]
        urc = [max_lon, max_lat]
        ulc = [max_lon, min_lat]

        coords = [llc, lrc, urc, ulc, llc]

        must.append({
            "bool": {
                "filter": {
                    "geo_shape": {
                        "location": {
                            "shape": {
                                "type": "polygon",  # Bad GeoJSON, but it's what Tosca does...
                                "coordinates": [coords]
                            }
                        }
                    }
                }
            }
        })

    if len(must) > 0:
        query["query"]["bool"]["must"] = must
    if len(should) > 0:
        query["query"]["bool"]["should"] = should

        # The must clause from the implicit time range sets the minimum matching should clauses to 0, override
        #  that to at least one so that we actually filter by wildcards
        query["query"]["bool"]["minimum_should_match"] = 1

    return query
