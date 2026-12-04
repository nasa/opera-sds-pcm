from typing import Generator, Any

from opensearchpy import OpenSearch
from opensearchpy.exceptions import RequestError

from opera_commons.logger import logger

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


def pit_scan(
        client: OpenSearch, *,
        index: str,
        query: dict,
        keep_alive: str | None = None,
        size: int | None = None
) -> Generator[dict, None, Any]:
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
                response = client.search(body=query)
            except RequestError as e:
                # Servers without _shard_doc reject the first search; page on _id instead.
                fallback_sort = _sort_with_tiebreaker(caller_sort, DOC_ID)

                if not first_page or SHARD_DOC not in str(e) or fallback_sort == query['sort']:
                    raise

                logger.warning(f'This server cannot sort on {SHARD_DOC}; paging on {DOC_ID} instead')
                query['sort'] = fallback_sort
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
