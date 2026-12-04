"""Tests for util.opensearch_helpers.pit_scan paging."""

import copy
from unittest.mock import MagicMock

import pytest
from opensearchpy.exceptions import RequestError

from util.opensearch_helpers import pit_scan

INDEX = {"_index": "asc"}
SHARD_DOC = {"_shard_doc": "asc"}
DOC_ID = {"_id": "asc"}
NO_SHARD_DOC = RequestError(
    400,
    "search_phase_execution_exception",
    {"error": {"root_cause": [{"reason": "No mapping found for [_shard_doc] in order to sort on"}]}},
)


def _client(pages, rejects=None):
    """
    A client whose searches return the given pages of hits, then nothing.

    rejects: called with each search body; an exception it returns is raised
    instead of answering, without consuming a page.
    """
    client = MagicMock()
    client.indices.get.return_value = {"some_index": {}}
    client.create_pit.return_value = {"pit_id": "pit-1"}
    bodies = []
    responses = iter(pages + [[]])

    def search(body):
        bodies.append(copy.deepcopy(body))
        error = rejects(body) if rejects else None
        if error:
            raise error
        hits = next(responses)
        # like the server, return sort values only when the search sorts
        if not body.get("sort"):
            hits = [{k: v for k, v in hit.items() if k != "sort"} for hit in hits]
        return {"hits": {"hits": hits}}

    client.search.side_effect = search
    return client, bodies


def _hit(n):
    return {"_id": f"doc-{n}", "sort": [n]}


def _sorts_on_shard_doc(body):
    return any(clause == SHARD_DOC for clause in body["sort"])


@pytest.mark.parametrize("query", [{}, {"sort": []}, {"sort": {}}, {"sort": None}])
def test_missing_or_empty_sort_pages_on_index_and_shard_doc(query):
    client, bodies = _client([[_hit(1), _hit(2)], [_hit(3)]])

    ids = [hit["_id"] for hit in pit_scan(client, index="some_index", query=query, size=2)]

    assert ids == ["doc-1", "doc-2", "doc-3"]
    assert all(body["sort"] == [INDEX, SHARD_DOC] for body in bodies)
    assert "search_after" not in bodies[0]
    assert bodies[1]["search_after"] == [2]
    assert bodies[2]["search_after"] == [3]


@pytest.mark.parametrize("caller_sort,expected", [
    ([{"creation_timestamp": {"order": "desc"}}], [{"creation_timestamp": {"order": "desc"}}, INDEX, SHARD_DOC]),
    ({"@timestamp": {"order": "asc"}}, [{"@timestamp": {"order": "asc"}}, INDEX, SHARD_DOC]),
    (["@timestamp", "_doc"], ["@timestamp", "_doc", INDEX, SHARD_DOC]),
    # _shard_doc and _id are unique within one index only
    ([{"@timestamp": "asc"}, {"_shard_doc": "desc"}], [{"@timestamp": "asc"}, {"_shard_doc": "desc"}, INDEX]),
    ("_id", ["_id", INDEX]),
    # the index alone is not unique
    ([{"_index": "desc"}], [{"_index": "desc"}, SHARD_DOC]),
])
def test_a_sort_from_the_caller_is_kept_and_gets_a_tiebreaker(caller_sort, expected):
    client, bodies = _client([[_hit(1)]])

    list(pit_scan(client, index="some_index", query={"sort": caller_sort}))

    assert all(body["sort"] == expected for body in bodies)


@pytest.mark.parametrize("caller_sort", [
    [{"@timestamp": "asc"}, "_index", {"_shard_doc": "desc"}],
    [{"_index": "asc"}, {"_id": "asc"}],
])
def test_a_sort_that_is_already_unique_gets_no_tiebreaker(caller_sort):
    client, bodies = _client([[_hit(1)]])

    list(pit_scan(client, index="some_index", query={"sort": caller_sort}))

    assert all(body["sort"] == caller_sort for body in bodies)


def test_the_query_of_the_caller_is_not_changed_so_it_can_be_reused():
    client, bodies = _client([[_hit(1), _hit(2)], [_hit(3)]])
    query = {"query": {"match_all": {}}, "sort": []}
    before = copy.deepcopy(query)

    list(pit_scan(client, index="some_index", query=query, size=2))
    assert query == before

    client, bodies = _client([[_hit(4)]])
    list(pit_scan(client, index="other_index", query=query, size=2))
    assert "search_after" not in bodies[0]


def test_a_server_without_shard_doc_is_paged_on_id():
    client, bodies = _client(
        [[_hit(1), _hit(2)], [_hit(3)]],
        rejects=lambda body: NO_SHARD_DOC if _sorts_on_shard_doc(body) else None,
    )
    caller_sort = [{"creation_timestamp": {"order": "asc"}}]

    ids = [hit["_id"] for hit in pit_scan(client, index="some_index", query={"sort": caller_sort}, size=2)]

    assert ids == ["doc-1", "doc-2", "doc-3"]
    assert bodies[0]["sort"] == caller_sort + [INDEX, SHARD_DOC]
    assert all(body["sort"] == caller_sort + [INDEX, DOC_ID] for body in bodies[1:])
    assert "search_after" not in bodies[1]
    assert bodies[2]["search_after"] == [2]
    client.delete_pit.assert_called_once_with(body={"pit_id": ["pit-1"]})


def test_other_request_errors_are_raised():
    error = RequestError(400, "search_phase_execution_exception",
                         {"error": {"root_cause": [{"reason": "No mapping found for [nope] in order to sort on"}]}})
    client, bodies = _client([[_hit(1)]], rejects=lambda body: error)

    with pytest.raises(RequestError):
        list(pit_scan(client, index="some_index", query={"sort": [{"nope": "asc"}]}))

    assert len(bodies) == 1
    client.delete_pit.assert_called_once_with(body={"pit_id": ["pit-1"]})


def test_a_caller_sort_on_shard_doc_is_not_retried_on_a_server_without_it():
    client, bodies = _client([[_hit(1)]], rejects=lambda body: NO_SHARD_DOC)

    with pytest.raises(RequestError):
        list(pit_scan(client, index="some_index", query={"sort": [{"_index": "asc"}, {"_shard_doc": "asc"}]}))

    assert len(bodies) == 1


def test_the_point_in_time_is_deleted_when_the_scan_ends():
    client, _ = _client([[_hit(1)]])

    list(pit_scan(client, index="some_index", query={"sort": []}))

    client.delete_pit.assert_called_once_with(body={"pit_id": ["pit-1"]})
