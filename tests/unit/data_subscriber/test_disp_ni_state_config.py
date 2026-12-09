"""The forward state config: its id, what makes it complete and final, and the queries that find it again."""

import fnmatch
import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from data_subscriber.gslc import disp_ni_constants as c
from data_subscriber.gslc import disp_ni_state_config as sc


@pytest.fixture
def written(monkeypatch):
    """The metadata create_state_config handed to the dataset writer."""
    calls = []
    monkeypatch.setattr(sc, "create_state_config_dataset", lambda **kwargs: calls.append(kwargs))
    return calls


def entries(n_complete, n_total=5):
    return [{c.SENSING_DATE: f"2026010{i + 1}", c.IS_COMPLETE: i < n_complete} for i in range(n_total)]


def create(window_entries=None, **overrides):
    kwargs = dict(
        frame_id=26410, sensing_date="20260105", k=5, m=3,
        window_sensing_dates=[e[c.SENSING_DATE] for e in (window_entries or entries(5))],
        window_entries=window_entries or entries(5), product_paths={c.GSLC_DATASET_TYPE: ["s3://a.h5"]},
        frequency="frequencyA", polarization="HH", compressed_gslc_satisfied=True, compressed_gslc_ids=["cg1"],
        bounding_box=[-118.0, 34.0, -116.0, 35.0], save_compressed_slc=False, start_time="2026-01-05T00:00:00")
    kwargs.update(overrides)
    return sc.create_state_config(**kwargs)


def test_the_id_names_k_m_frame_and_date():
    assert sc.make_state_config_id(26410, "20260108", 15, 6) == \
        "disp_ni-kcycle-k15-m6-f26410-20260108-state-config"


def test_a_complete_state_config_with_nothing_pending_is_final(written):
    state_config_id, meta = create()

    assert state_config_id == "disp_ni-kcycle-k5-m3-f26410-20260105-state-config"
    assert meta[c.IS_COMPLETE] and meta[c.COMPRESSED_GSLC_FINAL] and meta[c.ALL_DATES_COMPLETE]
    assert meta[c.COMPLETENESS_REASON] == "ready: 5 GSLCs + 1 compressed GSLCs"
    assert meta[c.PROCESSING_MODE] == "forward"
    assert meta["id"] == state_config_id and meta[c.STATE_CONFIG_TYPE] == c.DISP_NI_KCYCLE_STATE_CONFIG
    assert written[0]["dataset_type"] == c.DISP_NI_KCYCLE_STATE_CONFIG
    assert written[0]["dataset_name"] == state_config_id


def test_a_window_with_a_missing_gslc_is_incomplete(written):
    _, meta = create(window_entries=entries(4))

    assert not meta[c.IS_COMPLETE] and not meta[c.ALL_DATES_COMPLETE]
    assert meta[c.DATES_COMPLETE] == 4 and meta[c.DATES_EXPECTED] == 5
    assert meta[c.COMPLETENESS_REASON] == "K-window incomplete: 4/5 GSLCs found"


def test_a_window_of_fewer_than_k_dates_is_incomplete_even_with_every_gslc_found(written):
    _, meta = create(window_entries=entries(3, n_total=3))

    assert not meta[c.IS_COMPLETE]
    assert meta[c.COMPLETENESS_REASON] == "K-window incomplete: 3/5 GSLCs found"


def test_a_pending_compressed_gslc_keeps_a_complete_state_config_from_being_final(written):
    _, meta = create(compressed_gslc_pending=["20251226", "20260107"])

    assert meta[c.IS_COMPLETE] and not meta[c.COMPRESSED_GSLC_FINAL]
    assert meta[c.COMPRESSED_GSLC_PENDING] == ["20251226", "20260107"]
    assert meta[c.COMPLETENESS_REASON].endswith("awaiting compressed GSLCs at 20251226,20260107")


def test_an_unsatisfied_compressed_gslc_lookup_makes_it_incomplete_with_the_reason(written):
    _, meta = create(compressed_gslc_satisfied=False, compressed_gslc_detail="error: ES down")

    assert not meta[c.IS_COMPLETE]
    assert meta[c.COMPLETENESS_REASON] == "incomplete: 5/5 GSLCs found, error: ES down"


def test_mixed_channels_make_it_incomplete_with_the_reason(written):
    _, meta = create(channel_detail="mixed frequencies/polarizations [('frequencyA', 'HH'), ('frequencyA', 'VV')]",
                     frequency=None, polarization=None)

    assert not meta[c.IS_COMPLETE]
    assert "mixed frequencies/polarizations" in meta[c.COMPLETENESS_REASON]


def test_a_superseded_state_config_says_so_and_keeps_its_structural_completeness(written):
    _, meta = create(superseded_by=c.SUPERSEDED_BY_HISTORICAL_PROCESSING)

    assert meta[c.IS_COMPLETE]
    assert meta[c.SUPERSEDED_BY] == "historical_processing" and c.SUPERSEDED_AT in meta
    assert meta[c.COMPLETENESS_REASON].endswith("superseded_by=historical_processing")


def test_a_state_config_that_is_not_superseded_has_no_superseded_fields(written):
    _, meta = create()

    assert c.SUPERSEDED_BY not in meta and c.SUPERSEDED_AT not in meta


def test_the_job_inputs_and_what_to_do_are_on_the_state_config(written):
    _, meta = create(save_compressed_slc=True)

    assert meta[c.SAVE_COMPRESSED_SLC] is True
    assert meta[c.PRODUCT_PATHS] == {c.GSLC_DATASET_TYPE: ["s3://a.h5"]}
    assert (meta[c.FREQUENCY], meta[c.POLARIZATION]) == ("frequencyA", "HH")
    assert meta[c.BOUNDING_BOX] == [-118.0, 34.0, -116.0, 35.0]
    assert meta[c.COMPRESSED_GSLC_IDS] == ["cg1"]


def test_non_final_state_configs_of_the_batch_procs_k_and_m_are_found_oldest_first():
    es = MagicMock()
    es.query.return_value = [{"_id": "x"}]

    assert sc.query_non_final_state_configs(es, 26410, 5, 3, after_sensing_date="20260105") == [{"_id": "x"}]

    body = es.query.call_args.kwargs["body"]
    must = body["query"]["bool"]["must"]
    assert {"term": {"metadata.frame_id": 26410}} in must
    assert {"term": {"metadata.k": 5}} in must and {"term": {"metadata.m": 3}} in must
    assert {"range": {"metadata.sensing_date": {"gt": "20260105"}}} in must
    must_not = body["query"]["bool"]["must_not"]
    assert {"term": {"metadata.compressed_gslc_final": True}} in must_not
    assert {"exists": {"field": "metadata.superseded_by"}} in must_not
    assert body["sort"] == [{"metadata.sensing_date": {"order": "asc"}}]


def test_a_missing_state_config_is_found_as_empty():
    es = MagicMock()
    es.search_by_id.return_value = {"found": False}

    assert sc.find_state_config(es, "disp_ni-kcycle-k5-m3-f1-20260105-state-config") == ({}, None)


@pytest.mark.parametrize("engine, path", [
    ("opensearch", "opensearch/grq_os_templates/os_template_disp_ni_kcycle_state_config.json"),
    ("elasticsearch", "elasticsearch/grq_es_templates/es_template_disp_ni_kcycle_state_config.json"),
])
def test_the_state_config_index_template_matches_its_index_and_its_priority_is_unique(engine, path):
    # Two GRQ templates of one engine with the same priority and overlapping patterns fail a fresh deploy
    files = Path(__file__).parents[3] / "conf" / "sds" / "files"
    template = json.loads((files / path).read_text())

    assert any(fnmatch.fnmatchcase("grq_1_disp_ni-kcycle-state-config-2026.12", p) for p in template["index_patterns"])
    priorities = [json.JSONDecoder().raw_decode(f.read_text())[0].get("priority") for f in (files / path).parent.glob("*.json")]
    priorities = [p for p in priorities if p is not None]
    assert len(priorities) == len(set(priorities)), f"{engine} template priorities collide: {priorities}"
