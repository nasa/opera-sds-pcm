"""gslc_catalog_ingest makes one metadata-only L2_GSLC_NI dataset per GSLC of a DISP-NI frame.

The datasets are what start the DISP-NI k-cycle evaluator. Only GSLCs of frames in the DISP-NI CBDB are cataloged,
and only in the frame's mode and coverage; a GSLC GRQ already has is skipped; and the dataset holds the GSLC's own
file paths, never those of the QA_STATS.h5 CMR lists next to it. CMR and GRQ are mocked.
"""

import json
from datetime import datetime
from pathlib import PurePath
from unittest.mock import MagicMock

import pytest

from data_subscriber.gslc import disp_ni_constants as c
from data_subscriber.gslc.gslc_catalog_ingest import GslcCatalogIngest, parse_frame_ids
from data_subscriber.gslc.gslc_utils import NisarFrame
from opera_commons.constants import product_metadata as pm

FRAME_26410 = NisarFrame(frame_number=26410, nisar_frames={"151_?_011"}, mode="4005", coverage="F",
                         sensing_datetimes=[datetime(2026, 1, 1, 15, 50, 41)])
FRAME_8109 = NisarFrame(frame_number=8109, nisar_frames={"047_?_014"}, mode="2005", coverage="F",
                        sensing_datetimes=[datetime(2026, 1, 3, 9, 0, 0)])
FRAME_DB = {26410: FRAME_26410, 8109: FRAME_8109}
POINTS = [(-118.0, 34.0), (-117.0, 35.0), (-116.0, 34.5), (-118.0, 34.0)]


def granule(cycle=4, track=151, frame=11, mode="4005", pol="DHDH", day="20260101", coverage="F", counter="001"):
    start = f"{day}T155041"
    return (f"NISAR_L2_PR_GSLC_{cycle:03d}_{track:03d}_A_{frame:03d}_{mode}_{pol}_A_{start}_{start[:-2]}58_P05023_N_"
            f"{coverage}_J_{counter}")


def cmr_item(granule_ur, revision_id=1):
    base = f"s3://asf-cumulus-prod-nisar-products/NISAR_L2_GSLC_PROVISIONAL_V1/{granule_ur}/{granule_ur}"
    https = f"https://nisar.asf.earthdatacloud.nasa.gov/NISAR/NISAR_L2_GSLC_PROVISIONAL_V1/{granule_ur}/{granule_ur}"
    return {
        "umm": {
            "GranuleUR": granule_ur,
            "TemporalExtent": {"RangeDateTime": {"BeginningDateTime": "2026-01-01T15:50:41.000Z",
                                                 "EndingDateTime": "2026-01-01T15:50:58.000Z"}},
            "SpatialExtent": {"HorizontalSpatialDomain": {"Geometry": {"GPolygons": [{"Boundary": {"Points": [
                {"Longitude": lon, "Latitude": lat} for lon, lat in POINTS]}}]}}},
            "RelatedUrls": [{"URL": f"{base}.h5"}, {"URL": f"{base}_QA_STATS.h5"},
                            {"URL": f"{https}.h5"}, {"URL": f"{https}_QA_STATS.h5"},
                            {"URL": f"{https}.h5.md5"}],
        },
        "meta": {"revision-id": revision_id, "revision-date": "2026-01-02T00:00:00.000Z"},
    }


@pytest.fixture
def cmr(monkeypatch):
    """Mocks the CMR token and query; `cmr.items` is what CMR answers, `cmr.requests` what was asked."""
    state = type("Cmr", (), {"items": [], "requests": []})()

    async def fake_query(request_url, paramss):
        state.requests.append(paramss)
        return state.items

    monkeypatch.setattr("data_subscriber.gslc.gslc_catalog_ingest.get_cmr_token",
                        lambda *args, **kwargs: ("cmr.example", "token", None, None, None))
    monkeypatch.setattr(GslcCatalogIngest, "_async_query", staticmethod(fake_query))
    return state


@pytest.fixture
def ingester():
    return GslcCatalogIngest({}, FRAME_DB, es_conn=None)


@pytest.fixture(autouse=True)
def in_tmp_dir(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)   # the datasets are directories in the job's working directory
    return tmp_path


def met(granule_ur):
    with open(f"{granule_ur}/{granule_ur}.met.json") as f:
        return json.load(f)


def dataset(granule_ur):
    with open(f"{granule_ur}/{granule_ur}.dataset.json") as f:
        return json.load(f)


def ingest(ingester, **kwargs):
    kwargs = {"frame_ids": None, "start_date": "2026-01-01T00:00:00Z", "end_date": "2026-01-02T00:00:00Z",
              "use_temporal": False, **kwargs}
    return ingester.ingest(**kwargs)


def test_a_gslc_of_a_cbdb_frame_becomes_a_dataset_with_the_fields_the_evaluator_reads(cmr, ingester):
    cmr.items = [cmr_item(granule())]

    assert ingest(ingester) == 1

    meta = met(granule())
    assert meta[c.FRAME_ID] == 26410
    assert meta[c.GSLC_NISAR_FRAME] == "151_A_011"
    assert (meta[c.GSLC_TRACK], meta[c.GSLC_FRAME], meta[c.ACQUISITION_CYCLE]) == (151, 11, 4)
    assert meta[c.GSLC_ACQUISITION_TS] == "2026-01-01T15:50:41"
    assert meta[c.SENSING_DATE] == "20260101"
    assert (meta[c.GSLC_MODE], meta[c.GSLC_POLARIZATION], meta[c.GSLC_COVERAGE], meta[c.GSLC_CRID]) == \
           ("4005", "DHDH", "F", "P05023")
    assert meta[c.GSLC_CATALOG_INGEST] is True
    assert meta[c.GSLC_REVISION_ID] == 1
    assert meta[c.BOUNDING_BOX][0] == {"lat": 34.0, "lon": -118.0}


def test_only_the_gslcs_own_h5_is_kept_not_its_qa_stats(cmr, ingester):
    cmr.items = [cmr_item(granule())]

    ingest(ingester)

    meta = met(granule())
    assert [PurePath(path).name for path in meta[c.GSLC_PRODUCT_S3_PATHS]] == [f"{granule()}.h5"]
    assert [PurePath(path).name for path in meta[c.GSLC_PRODUCT_HTTPS_PATHS]] == [f"{granule()}.h5"]
    assert meta[c.GSLC_PRODUCT_S3_PATHS][0].startswith("s3://")
    assert meta[c.GSLC_PRODUCT_HTTPS_PATHS][0].startswith("https://")


def test_the_dataset_descriptor_goes_into_the_l2_gslc_ni_index(cmr, ingester):
    cmr.items = [cmr_item(granule())]

    ingest(ingester)

    descriptor = dataset(granule())
    assert descriptor["index"]["suffix"].startswith("1_l2_gslc_ni-")
    assert "creation_timestamp" in descriptor and "creation_time" not in descriptor
    assert descriptor[pm.START_TIME] == "2026-01-01T15:50:41.000Z"
    assert descriptor["location"]["type"] == "Polygon"


def test_a_gslc_of_a_frame_not_in_the_cbdb_is_not_cataloged(cmr, ingester):
    cmr.items = [cmr_item(granule(track=99, frame=5))]

    assert ingest(ingester) == 0


@pytest.mark.parametrize("kwargs", [{"mode": "2005"}, {"coverage": "P"}], ids=["other-mode", "partial-coverage"])
def test_a_gslc_not_in_the_frames_mode_and_coverage_is_not_cataloged(cmr, ingester, kwargs):
    cmr.items = [cmr_item(granule(**kwargs))]

    assert ingest(ingester) == 0


def test_a_gslc_that_is_not_a_gslc_granule_id_is_skipped(cmr, ingester):
    cmr.items = [cmr_item("NISAR_L2_PR_GCOV_004_151_A_011_4005_DHDH_A_20260101T155041_20260101T155058_P05023_N_F_J_001")]

    assert ingest(ingester) == 0


def test_dates_the_cbdb_does_not_list_are_cataloged_too(cmr, ingester):
    # The CBDB lists 2026-01-01 only; the evaluator decides what the other dates are for
    cmr.items = [cmr_item(granule(day="20260101")), cmr_item(granule(cycle=5, day="20260113")),
                 cmr_item(granule(cycle=9, day="20260301"))]

    assert ingest(ingester) == 3


def test_a_gslc_grq_already_has_is_skipped(cmr):
    es_conn = MagicMock()
    es_conn.es.search.return_value = {"hits": {"total": {"value": 1}}}
    cmr.items = [cmr_item(granule())]

    assert ingest(GslcCatalogIngest({}, FRAME_DB, es_conn=es_conn)) == 0
    assert es_conn.es.search.call_args.kwargs["index"] == c.GSLC_INDEX


def test_a_gslc_is_cataloged_when_the_grq_check_fails(cmr):
    es_conn = MagicMock()
    es_conn.es.search.side_effect = RuntimeError("GRQ is down")
    cmr.items = [cmr_item(granule())]

    assert ingest(GslcCatalogIngest({}, FRAME_DB, es_conn=es_conn)) == 1


def test_a_granule_listed_twice_is_cataloged_once(cmr, ingester):
    cmr.items = [cmr_item(granule()), cmr_item(granule(), revision_id=2)]

    assert ingest(ingester) == 1


def test_the_timer_queries_by_revision_time_for_every_production_gslc(cmr, ingester):
    cmr.items = []

    ingest(ingester)

    (params,) = cmr.requests[0]
    assert params["revision_date"] == "2026-01-01T00:00:00Z,2026-01-02T00:00:00Z"
    assert "temporal" not in params
    assert params["attribute[]"] == ["string,PRODUCTION_PIPELINE,PR"]
    assert params["ShortName[]"] == ["NISAR_L2_GSLC_V1"]   # settings has no GSLC_COLLECTION, so the validated one


def test_a_sensing_time_query_uses_the_temporal_extent(cmr, ingester):
    ingest(ingester, use_temporal=True)

    (params,) = cmr.requests[0]
    assert params["temporal"] == "2026-01-01T00:00:00Z,2026-01-02T00:00:00Z"
    assert "revision_date" not in params


def test_frame_ids_query_each_frame_in_its_own_mode_and_coverage(cmr, ingester):
    ingest(ingester, frame_ids=[26410, 8109], use_temporal=True)

    requests = cmr.requests[0]
    assert len(requests) == 2
    attributes = {request["attribute[]"][0]: request["attribute[]"] for request in requests}
    assert "int,FREQUENCY_A_RANGE_BANDWIDTH,40" in attributes["int,TRACK_NUMBER,151"]
    assert "int,FRAME_NUMBER,11" in attributes["int,TRACK_NUMBER,151"]
    assert "int,FREQUENCY_A_RANGE_BANDWIDTH,20" in attributes["int,TRACK_NUMBER,47"]
    assert "int,FRAME_NUMBER,14" in attributes["int,TRACK_NUMBER,47"]


def test_frame_ids_keep_out_the_gslcs_of_other_frames(cmr, ingester):
    cmr.items = [cmr_item(granule()), cmr_item(granule(track=47, frame=14, mode="2005", day="20260103"))]

    assert ingest(ingester, frame_ids=[8109], use_temporal=True) == 1


def test_a_frame_id_not_in_the_cbdb_is_an_error(cmr, ingester):
    with pytest.raises(RuntimeError, match="Frame not in DISP-NI frame DB"):
        ingest(ingester, frame_ids=[12345])


def test_a_native_id_queries_that_granule_and_drops_the_dates(cmr, ingester):
    cmr.items = [cmr_item(granule())]

    assert ingest(ingester, native_id=granule(), start_date=None, end_date=None) == 1

    (params,) = cmr.requests[0]
    assert params["native-id[]"] == [granule()]
    assert "temporal" not in params and "revision_date" not in params


def test_a_native_id_that_is_not_a_gslc_is_rejected(cmr, ingester):
    with pytest.raises(ValueError, match="is not a NISAR GSLC granule id"):
        ingest(ingester, native_id="NISAR_L2_PR_GCOV_004_151_A_011_4005_DHDH_A_20260101T155041_20260101T155058_P05023_N_F_J_001")


def test_a_query_with_neither_dates_nor_a_native_id_is_rejected(cmr, ingester):
    with pytest.raises(ValueError, match="start and end date or a native_id"):
        ingest(ingester, start_date=None, end_date=None)


@pytest.mark.parametrize("value, expected", [
    ("26410,8109", [26410, 8109]), ("26410 8109", [26410, 8109]), ([26410, "8109"], [26410, 8109]),
    ("", []), (None, []),
])
def test_frame_ids_parse_from_the_job_parameter(value, expected):
    assert parse_frame_ids(value) == expected


@pytest.mark.parametrize("collection", ["NISAR_L2_GSLC_PROVISIONAL_V1", "NISAR_L2_GSLC_V1"])
def test_the_query_asks_cmr_for_the_collection_in_settings(cmr, collection):
    ingester = GslcCatalogIngest({"DISP_NI": {"GSLC_COLLECTION": collection}}, FRAME_DB, es_conn=None)

    ingest(ingester)

    (params,) = cmr.requests[0]
    assert params["ShortName[]"] == [collection]


def test_a_settings_collection_that_is_not_a_gslc_one_stops_the_ingest_before_it_queries(cmr):
    ingester = GslcCatalogIngest({"DISP_NI": {"GSLC_COLLECTION": "NISAR_L2_GCOV_V1"}}, FRAME_DB, es_conn=None)

    with pytest.raises(ValueError, match="not a NISAR GSLC collection"):
        ingest(ingester)

    assert cmr.requests == []
