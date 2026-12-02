from typing import Generator, Any

import backoff
from opensearchpy import OpenSearch
from opensearchpy.exceptions import RequestError

from opera_commons.logger import logger
from util.backoff_util import backoff_logger

# A sort ends in these keys so that no two documents share its values.
# "_shard_doc" is the shard number within its index and the document's position
# in that shard, so it is unique within one index only; "_index" makes it unique
# across the indices of a pattern. "_shard_doc" is only valid in a point-in-time
# search. "_id" stands in for it on servers without it, at the cost of loading
# fielddata for the _id field.
INDEX = '_index'
SHARD_DOC = '_shard_doc'
DOC_ID = '_id'


def _sort_field(clause) -> str | None:
    """The field a sort clause sorts on, e.g. "f", {"f": "asc"} or {"f": {"order": "asc"}}."""
    if isinstance(clause, str):
        return clause
    if isinstance(clause, dict) and len(clause) == 1:
        return next(iter(clause))
    return None


def _sort_with_tiebreaker(sort, doc_key: str) -> list:
    """
    The caller's sort as a list of clauses whose values are unique per document.

    search_after resumes strictly after the sort values of the last hit, and the
    server adds no tiebreaker of its own. Documents that share those values with
    the last hit of a page would be skipped, so a sort that is missing, empty or
    not unique gets the index and a per-document key appended.
    """
    if not sort:
        clauses = []
    elif isinstance(sort, (list, tuple)):
        clauses = list(sort)
    else:
        clauses = [sort]

    fields = {_sort_field(clause) for clause in clauses}

    if INDEX not in fields:
        clauses.append({INDEX: 'asc'})
    if SHARD_DOC not in fields and DOC_ID not in fields:
        clauses.append({doc_key: 'asc'})

    return clauses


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

    # Page on a copy: the caller's query is left as it was, so a query that is
    # reused for another scan does not carry this scan's pit or search_after.
    caller_sort = query.get('sort')
    query = dict(query)

    if size is not None:
        if 'size' in query:
            logger.warning('Replacing size in provided query with size in kwarg')
        query['size'] = size
    elif 'size' not in query:
        query['size'] = 2_500

    if 'pit' in query:
        logger.warning('pit field already in query')

    query['sort'] = _sort_with_tiebreaker(caller_sort, SHARD_DOC)

    query['pit'] = {
        'id': pit_id,
        'keep_alive': keep_alive or '10m',
    }

    try:
        first_page = True

        while True:
            try:
                if ensure_no_partial:
                    response = partial_response_wrapper(client.search, body=query)
                else:
                    response = client.search(body=query)
            except RequestError as e:
                # Servers without _shard_doc reject the first search; page on _id instead.
                fallback_sort = _sort_with_tiebreaker(caller_sort, DOC_ID)

                if not first_page or SHARD_DOC not in str(e) or fallback_sort == query['sort']:
                    raise

                logger.warning(f'This server cannot sort on {SHARD_DOC}; paging on {DOC_ID} instead')
                query['sort'] = fallback_sort
                if ensure_no_partial:
                    response = partial_response_wrapper(client.search, body=query)
                else:
                    response = client.search(body=query)

            first_page = False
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
