import argparse
import json
import os.path
import subprocess
import sys
from datetime import timedelta
from functools import cache
from typing import Optional

from dateutil.parser import parse

from data_subscriber.gcov.gcov_granule_util import extract_frame_id, extract_track_id
from opera_commons.logger import logger
from util.common_util import backoff_wrapper
from util.opensearch_helpers import pit_scan


def get_parser():
    parser = argparse.ArgumentParser()

    parser.add_argument('context_file', help='Path to context file')

    return parser


@cache
def _get_es():
    from hysds.es_util import get_grq_es
    return get_grq_es()


@cache
def get_product_by_id(es, product_id, index=None):
    if index is None:
        index = 'grq'

    results = backoff_wrapper(
        es.es.search,
        body={
            "query": {
                "term": {
                    "id.keyword": product_id
                }
            }
        },
        index=index,
    )

    if len(results['hits']['hits']) == 0:
        return None

    current_granule = results["hits"]["hits"][0]

    return current_granule['_id'], current_granule['_index'], current_granule['_source']


def default_filter(product_id: str, product_type: str) -> tuple[bool, Optional[str]]:
    """Default filter: pass everything with no message"""
    return True, None


def _dswx_sar_get_input_coverage(grq_metadata: dict, product_type: str) -> set[str]:
    if product_type == 'L3_DSWx_S1':
        return set(rtc.split('_')[3] for rtc in grq_metadata.get('rtc_input_list', []))
    elif product_type == 'L3_DSWx_NI':
        return set(f'{extract_track_id(gcov)}_{extract_frame_id(gcov)}'
                   for gcov in grq_metadata.get('gcov_input_list', []))
    else:
        raise ValueError(product_type)


def dswx_sar_filter(product_id: str, product_type: str) -> tuple[bool, Optional[str]]:
    """DSWx-SAR: Pass unless input coverage is unchanged"""
    index_pattern = PRODUCT_INDEX_PATTERN_MAP[product_type]

    es = _get_es()

    if product_id == "UNKNOWN":
        return True, 'Could not determine product ID'

    current_granule = get_product_by_id(es, product_id, index=index_pattern)

    # 1. Grab GRQ doc of product (if none, let granule through but log warning)

    if current_granule is None:
        return True, 'Could not find new product\'s GRQ doc'
    else:
        current_granule_id, current_granule_index, current_granule = current_granule

    logger.info(f'Identified granule: {current_granule_id} [@{current_granule_index}]')

    # 2. Query for all granules with same config: input SC (expired + unexpired) OR no input SC w/ same tile ID and
    #      acquisition time within +/- of product's acq time

    input_id = current_granule['metadata'].get('input_granule_id', '')
    tile_id = current_granule['metadata']['tile_id']

    query = {
        "bool": {
            "must": [
                {
                    "term": {
                        "metadata.tile_id.keyword": tile_id
                    }
                }
            ],
            "should": [],
            "minimum_should_match": 1,
        }
    }

    if input_id.endswith('-state-config'):
        if input_id.endswith('-expired-state-config'):
            expired_scid = input_id
            base_scid = input_id.removesuffix('-expired-state-config') + '-state-config'
        else:
            expired_scid = input_id.removesuffix('-state-config') + '-expired-state-config'
            base_scid = input_id

        query['bool']['should'].extend([
            {
                "term": {
                    "metadata.input_granule_id.keyword": base_scid,
                }
            },
            {
                "term": {
                    "metadata.input_granule_id.keyword": expired_scid,
                }
            },
        ])

    sample_acquisition_ts = current_granule['metadata']['Files'][0]['acquisition_ts']
    sample_acquisition_ts = parse(sample_acquisition_ts)

    acq_window_start = sample_acquisition_ts - timedelta(minutes=5)
    acq_window_end = sample_acquisition_ts + timedelta(minutes=5)

    query['bool']['should'].append(
        {
            "range": {
                "metadata.Files.acquisition_ts": {
                    "gte": acq_window_start.isoformat() + 'Z',
                    "lte": acq_window_end.isoformat() + 'Z'
                }
            }
        }
    )

    results = list(pit_scan(
        es.es,
        index=index_pattern,
        query={
            "query": query,
            'sort': [
                {
                    "metadata.Files.creation_ts": {
                        "order": "desc"
                    }
                }
            ]
        },
        size=1000,
        keep_alive='2m'
    ))

    # 3. If only one granule returns in step 2, pass through. Otherwise, try to find next most recent granule
    #    (if none, pass w/o msg).

    if len(results) == 1:
        logger.info('Granule has no duplicates. Passing it through.')
        return True, 'Granule is not a duplicate'

    idx = None

    for i, doc in enumerate(results):
        if doc['_source']['id'] == current_granule['id']:
            idx = i
            break

    if idx is None:
        return True, 'query for duplicates returned unexpected results'

    # if (idx + 1) >= len(results):
    #     return True, None

    previous_granule = results[idx + 1]

    logger.info(f'Identified most recent duplicate: '
                f'{previous_granule["_id"]} [@{previous_granule["_index"]}]')

    # 4. Compare inputs: if sets are equal, withold granule with dedupe message; if there are more inputs in new
    #      granule, pass w/o message; IF MORE INPUTS IN OLD, PASS W/ WARNING.

    current_inputs = _dswx_sar_get_input_coverage(current_granule['metadata'], product_type)
    previous_inputs = _dswx_sar_get_input_coverage(previous_granule['_source']['metadata'], product_type)

    logger.info(f'Current inputs: {current_inputs}')
    logger.info(f'Previous inputs: {previous_inputs}')

    if current_inputs == previous_inputs:
        return False, 'Input coverage unchanged'
    elif previous_inputs < current_inputs:
        return True, 'Input coverage expanded'
    elif current_inputs < previous_inputs:
        return True, ('WARNING: Input coverage reduced -- this can happen if the previous granule was backfilled '
                      'without ISO XML metadata')
    else:
        return True, 'WARNING: Input coverage disjoint -- this should not happen'

PRODUCT_FILTER_MAP = {
    'L3_DSWx_S1': dswx_sar_filter,
    'L3_DSWx_NI': dswx_sar_filter,
}

PRODUCT_INDEX_PATTERN_MAP = {
    'L3_DSWx_S1': 'grq_*_l3_dswx_s1-*',
    'L3_DSWx_NI': 'grq_*_l3_dswx_ni-*',
}


def main(args):
    with open(args.context_file, 'r') as f:
        context = json.load(f)

    product_id = context.get('dataset_metadata', {}).get('FileName', 'UNKNOWN')
    dataset_type = context.get('dataset_metadata', {}).get('ProductType', 'UNKNOWN')
    logger.info(f'Product ID: {product_id}')
    logger.info(f'Dataset type: {dataset_type}')

    try:
        send_granule, msg = PRODUCT_FILTER_MAP.get(dataset_type, default_filter)(product_id, dataset_type)
    except Exception as e:
        send_granule = True
        msg = f'Could not evaluate filter: {e}'

        # TODO: Remove raise since a duplicate is preferred to a gap - we don't want to fail unless there's an error
        #       in the CNM-S script
        raise

    if send_granule:
        subprocess.check_call(
            [
                sys.executable,
                os.path.join(os.environ['HOME'], 'verdi/ops/CNM_product_delivery/product_delivery/utils/send_notify_msg.py'),
                args.context_file,
            ],
        )
    else:
        es = _get_es()

        doc_id, doc_index, _ = get_product_by_id(
            es,
            product_id,
            index=PRODUCT_INDEX_PATTERN_MAP.get(dataset_type)
        )

        backoff_wrapper(
            es.es.update,
            index=doc_index,
            id=doc_id,
            body={
                "doc": {
                    "daac_CNM_S_status": "SKIPPED",
                    "daac_CNM_S_skip_reason": msg
                },
                "doc_as_upsert": True,
            },
            refresh=True
        )

    return msg


if __name__ == '__main__':
    msg = None
    try:
        parser = get_parser()
        args = parser.parse_args()

        msg = main(args)
    except Exception as e:
        msg = str(e)
        logger.critical(msg)
        logger.exception(e)
        raise e
    finally:
        if msg:
            with open('_filter_message_details.txt', 'w') as f:
                f.write(msg + '\n')
