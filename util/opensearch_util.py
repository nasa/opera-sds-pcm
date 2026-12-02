from typing import Generator, Any

import backoff
from opensearchpy import OpenSearch

from opera_commons.logger import logger
from util.backoff_util import backoff_logger


# Point-in-time + search-after scan helper

def pit_scan(
        client: OpenSearch, *,
        index: str,
        query: dict,
        keep_alive: str | None = None,
        size: int | None = None,
        ensure_no_partial: bool = True,
) -> Generator[dict, None, Any]:
    """
    Run a query with point-in-time + search-after iteration.

    :param client: The OpenSearch client to execute the query with
    :param index: The index name or pattern to query
    :param query: The query to run
    :param keep_alive: How long the point-in-time context should be kept open without activity (default: "10m" (ten minutes))
    :param size: How many documents to return in each query page (default: 2,500). Can also be specified in the query parameter,
                 if both are provided, this parameter's value is preferred.
    :param ensure_no_partial: If True (default), ensure each page is returned with complete results, guarding against data loss
                              with transient shard failures.

    :return: A generator of individual result documents
    """
    if not client.indices.get(index=index):
        return "no matching indices"

    pit_id = client.create_pit(
        index=index,
        params={"keep_alive": keep_alive or '10m'},
    )['pit_id']

    logger.info(f'Opened point-in-time for {index}')

    if size is not None:
        if 'size' in query:
            logger.warning('Replacing size in provided query with size in kwarg')
        query['size'] = size
    elif 'size' not in query:
        query['size'] = 2_500

    if 'pit' in query:
        logger.warning('pit field already in query')

    if 'sort' not in query:
        query['sort'] = {'@timestamp': {'order': 'asc'}}

    query['pit'] = {
        'id': pit_id,
        'keep_alive': keep_alive or '10m',
    }

    try:
        while True:
            if ensure_no_partial:
                response = partial_response_wrapper(client.search, body=query)
            else:
                response = client.search(body=query)
            hits = response['hits']['hits']

            if not hits:
                logger.info('Reached end of search, breaking...')
                break

            for hit in hits:
                yield hit

            query['search_after'] = hits[-1]['sort']
    finally:
        client.delete_pit(body={'pit_id': [pit_id]})


# Partial response handling

class PartialResponse(Exception):
    pass


@backoff.on_exception(
    backoff.expo,
    PartialResponse,
    max_time=300,
    on_backoff=backoff_logger,
    interval=15
)
def partial_response_wrapper(func, *args, **kwargs):
    """
    Run an opensearch search query, checking for partial responses (shard failures), and retrying.

    :param func: The function to wrap. It must execute an opensearch search query and return the COMPLETE response.
    :param args: Arguments to pass to the wrapped function.
    :param kwargs: Keyword arguments to pass to the wrapped function.
    :key str index: If provided and free of wildcards, improves the specificity of partial response checks.

    :return: The complete opensearch search response.
    """
    try:
        from hysds.es_util import is_partial_search_response
    except ImportError:
        def is_partial_search_response(result, index=None):
            return False

    result = func(*args, **kwargs)

    if 'index' in kwargs and '*' not in kwargs['index']:
        index = kwargs['index']
    else:
        index = None

    if is_partial_search_response(result, index=index):
        raise PartialResponse()

    return result
