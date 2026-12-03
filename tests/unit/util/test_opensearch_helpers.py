"""Tests for util.opensearch_helpers.pit_scan paging."""

from unittest.mock import MagicMock

import pytest

from util.opensearch_helpers import pit_scan

DEFAULT_SORT = {"@timestamp": {"order": "asc"}}


def _client(pages):
    """A client whose searches return the given pages of hits, then nothing."""
    client = MagicMock()
    client.indices.get.return_value = {"some_index": {}}
    client.create_pit.return_value = {"pit_id": "pit-1"}
    bodies = []
    responses = iter(pages + [[]])

    def search(body):
        bodies.append(dict(body))
        hits = next(responses)
        # like the server, return sort values only when the search sorts
        if not body.get("sort"):
            hits = [{k: v for k, v in hit.items() if k != "sort"} for hit in hits]
        return {"hits": {"hits": hits}}

    client.search.side_effect = search
    return client, bodies


def _hit(n):
    return {"_id": f"doc-{n}", "sort": [n]}


@pytest.mark.parametrize("query", [{}, {"sort": []}, {"sort": {}}, {"sort": None}])
def test_missing_or_empty_sort_gets_the_default_and_pages(query):
    client, bodies = _client([[_hit(1), _hit(2)], [_hit(3)]])

    ids = [hit["_id"] for hit in pit_scan(client, index="some_index", query=query, size=2)]

    assert ids == ["doc-1", "doc-2", "doc-3"]
    assert all(body["sort"] == DEFAULT_SORT for body in bodies)
    assert "search_after" not in bodies[0]
    assert bodies[1]["search_after"] == [2]
    assert bodies[2]["search_after"] == [3]


def test_a_sort_from_the_caller_is_kept():
    caller_sort = [{"creation_timestamp": {"order": "desc"}}]
    client, bodies = _client([[_hit(1)]])

    list(pit_scan(client, index="some_index", query={"sort": caller_sort}))

    assert all(body["sort"] == caller_sort for body in bodies)


def test_the_point_in_time_is_deleted_when_the_scan_ends():
    client, _ = _client([[_hit(1)]])

    list(pit_scan(client, index="some_index", query={"sort": []}))

    client.delete_pit.assert_called_once_with(body={"pit_id": ["pit-1"]})
