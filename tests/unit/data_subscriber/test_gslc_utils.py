"""DISP-NI frame database loading and NISAR GSLC naming.

The frame database drives DISP-NI historical processing, and every GSLC the query finds is keyed
by fields parsed from its granule id. A pattern that does not match real NISAR names (the old
L2_GSLC_NI pattern expected an "F" before the frame number) would leave nothing to process.
"""

import json
import re
from datetime import datetime
from pathlib import Path

import pytest

from data_subscriber.cslc_utils import split_download_batch_id
from data_subscriber.gslc.gslc_utils import (DEFAULT_GSLC_COLLECTION, NisarFrame, build_gslc_cmr_attributes,
                                             gslc_collection,
                                             gslc_download_batch_id, gslc_unique_id, nisar_frame_of,
                                             parse_gslc_granule_id, process_disp_ni_frame_db)
from util.conf_util import SettingsConf

TEST_DATA = Path(__file__).parent / "test_data"
DISP_NI_DB = str(TEST_DATA / "opera-nisar-disp-consistent-gslc.json")

# The GSLC sample named in the DISP-NI ICS
ICS_SAMPLE_GSLC = "NISAR_L2_PR_GSLC_004_151_A_011_4005_DHDH_A_20251108T155041_20251108T155058_X05009_N_P_J_001"


def test_frame_database_gives_each_frame_its_nisar_frame_mode_coverage_and_sorted_dates():
    frame_db = process_disp_ni_frame_db(DISP_NI_DB)

    frame = frame_db[26410]
    assert frame.frame_number == 26410
    assert frame.nisar_frames == {"151_?_011"}
    assert (frame.mode, frame.coverage) == ("4005", "P")
    assert frame.sensing_datetimes[0] == datetime(2025, 11, 8, 15, 50, 41)
    assert frame.sensing_datetimes == sorted(frame.sensing_datetimes)
    assert len(frame.sensing_datetimes) == 26
    assert len(frame_db) == 1105

    assert frame_db[12573].nisar_frames == {"072_?_078"}
    assert (frame_db[61].mode, frame_db[61].coverage) == ("2005", "P")


@pytest.mark.parametrize("frame_id, nisar_frame", [(26410, "151_?_011"), (0, "001_?_001"), (175, "001_?_176"),
                                                   (176, "002_?_001")])
def test_a_disp_ni_frame_is_one_nisar_track_and_frame(frame_id, nisar_frame):
    assert nisar_frame_of(frame_id) == nisar_frame


def test_a_frame_covers_its_nisar_frame_in_either_pass_direction():
    frame = NisarFrame(frame_number=26410, nisar_frames={nisar_frame_of(26410)})

    assert frame.covers("151_A_011")
    assert frame.covers("151_D_011")
    assert not frame.covers("151_A_012")


def test_frame_database_sorts_dates_listed_out_of_order(tmp_path):
    db_file = tmp_path / "db.json"
    db_file.write_text(json.dumps({"data": {"5": {"common_mode": "4005", "common_coverage": "F", "sensing_time_list": [
        "2026-01-07T15:50:44", "2025-11-08T15:50:41", "2025-12-02T15:50:42"]}}}))

    frame = process_disp_ni_frame_db(str(db_file))[5]

    assert frame.sensing_datetimes == [datetime(2025, 11, 8, 15, 50, 41), datetime(2025, 12, 2, 15, 50, 42),
                                       datetime(2026, 1, 7, 15, 50, 44)]


@pytest.mark.parametrize("granule_id", [ICS_SAMPLE_GSLC, ICS_SAMPLE_GSLC + ".h5"], ids=["granule_id", "filename"])
def test_granule_id_parses_into_cycle_nisar_frame_mode_and_sensing_start(granule_id):
    gslc = parse_gslc_granule_id(granule_id)

    assert gslc.cycle == 4
    assert gslc.track == 151
    assert gslc.direction == "A"
    assert gslc.nisar_frame == "151_A_011"
    assert gslc.mode == "4005"
    assert gslc.polarization == "DHDH"
    assert gslc.mode_polarization == "4005_DHDH"
    assert gslc.sensing_start == datetime(2025, 11, 8, 15, 50, 41)
    assert gslc.coverage == "P"


def test_granule_ids_in_quad_and_single_pol_modes_parse_too():
    """The North America survey has 2005_QPDH and 0005_NADV granules, so the query must not choke on them."""
    assert parse_gslc_granule_id(ICS_SAMPLE_GSLC.replace("4005_DHDH", "2005_QPDH")).polarization == "QPDH"
    assert parse_gslc_granule_id(ICS_SAMPLE_GSLC.replace("4005_DHDH", "0005_NADV")).mode_polarization == "0005_NADV"


def test_a_granule_id_that_is_not_a_gslc_is_rejected():
    with pytest.raises(ValueError):
        parse_gslc_granule_id(ICS_SAMPLE_GSLC.replace("_GSLC_", "_GCOV_"))


def test_settings_pattern_matches_the_ics_sample_filename():
    """Regression: the frame group used to be F\\d{3}, which no real NISAR filename matches."""
    pattern = SettingsConf().cfg["PRODUCT_TYPES"]["L2_GSLC_NI"]["Pattern"]
    pattern = re.compile(pattern) if isinstance(pattern, str) else pattern

    match = pattern.match(ICS_SAMPLE_GSLC + ".h5")

    assert match is not None
    assert match.group("nisar_frame") == "011"


@pytest.mark.parametrize("mode, coverage, expected", [
    ("4005", "P", ["int,FREQUENCY_A_RANGE_BANDWIDTH,40", "int,FREQUENCY_B_RANGE_BANDWIDTH,5",
                   "string,FULL_FRAME,FALSE"]),
    ("2005", "F", ["int,FREQUENCY_A_RANGE_BANDWIDTH,20", "int,FREQUENCY_B_RANGE_BANDWIDTH,5",
                   "string,FULL_FRAME,TRUE"]),
], ids=["4005_partial", "2005_full"])
def test_cmr_attributes_select_the_frames_gslcs_in_its_mode_and_coverage(mode, coverage, expected):
    frame = NisarFrame(frame_number=26410, nisar_frames={nisar_frame_of(26410)}, mode=mode, coverage=coverage)

    attributes = build_gslc_cmr_attributes(frame)

    assert {"int,TRACK_NUMBER,151", "int,FRAME_NUMBER,11", "string,PRODUCTION_PIPELINE,PR"} <= set(attributes)
    assert set(expected) <= set(attributes)


def test_batch_ids_split_like_disp_s1_batch_ids():
    batch_id = gslc_download_batch_id(26410, 4)

    assert batch_id == "f26410_a4"
    assert split_download_batch_id(batch_id) == (26410, 4)
    assert gslc_unique_id(batch_id, "151_A_011") == "f26410_a4_151_A_011"


# ---------------------------------------------------------------------------------------------------------------
# The GSLC collection DISP-NI queries
# ---------------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("settings, expected", [
    ({"DISP_NI": {"GSLC_COLLECTION": "NISAR_L2_GSLC_PROVISIONAL_V1"}}, "NISAR_L2_GSLC_PROVISIONAL_V1"),
    ({"DISP_NI": {"GSLC_COLLECTION": "NISAR_L2_GSLC_V1"}}, "NISAR_L2_GSLC_V1"),
], ids=["provisional", "validated"])
def test_the_gslc_collection_is_the_one_settings_yaml_names(settings, expected):
    assert gslc_collection(settings) == expected


@pytest.mark.parametrize("settings", [{}, {"DISP_NI": {}}, {"DISP_NI": None}],
                         ids=["no_disp_ni", "no_key", "empty_block"])
def test_an_unset_gslc_collection_is_the_validated_one(settings):
    # A venue without the setting must not quietly process the less trusted data
    assert gslc_collection(settings) == "NISAR_L2_GSLC_V1"


@pytest.mark.parametrize("name", ["NISAR_L2_GCOV_V1", "NISAR_L2_GUNW_V1", "NISAR_L2_GSLC_BETA_V1", ""],
                         ids=["gcov", "gunw", "typo", "empty"])
def test_a_collection_that_is_not_a_gslc_one_is_refused_instead_of_guessed(name):
    with pytest.raises(ValueError, match="not a NISAR GSLC collection"):
        gslc_collection({"DISP_NI": {"GSLC_COLLECTION": name}})


def test_the_collection_a_job_uses_is_logged_with_where_it_came_from(caplog):
    with caplog.at_level("INFO"):
        gslc_collection({"DISP_NI": {"GSLC_COLLECTION": "NISAR_L2_GSLC_PROVISIONAL_V1"}})
        gslc_collection({})

    messages = [record.getMessage() for record in caplog.records if "takes its GSLCs" in record.getMessage()]
    assert messages == [
        "DISP-NI takes its GSLCs from the CMR collection NISAR_L2_GSLC_PROVISIONAL_V1 "
        "(DISP_NI.GSLC_COLLECTION in settings.yaml)",
        "DISP-NI takes its GSLCs from the CMR collection NISAR_L2_GSLC_V1 "
        "(the default, as DISP_NI.GSLC_COLLECTION is not set)"]


def test_the_shipped_settings_use_the_validated_collection():
    # DISP-NI processes validated GSLCs and never mixes them with provisional ones. Only the smoke test uses
    # provisional, and it sets that itself for its run (see the run_smoke_test.sh tests below).
    settings = SettingsConf(str(Path(__file__).parents[3] / "conf" / "settings.yaml")).cfg

    assert settings["DISP_NI"]["GSLC_COLLECTION"] == "NISAR_L2_GSLC_V1"
    assert gslc_collection(settings) == "NISAR_L2_GSLC_V1"


def test_the_default_gslc_collection_is_the_validated_one_the_walker_and_the_job_spec_share():
    # The walker's fallback, gslc_collection()'s fallback and the hysds-io default must be one and the same name
    import json

    hysds_io = json.loads((Path(__file__).parents[3] / "docker" / "hysds-io.json.gslc_query_hist").read_text())
    (param,) = [p for p in hysds_io["params"] if p["name"] == "gslc_collection"]

    assert DEFAULT_GSLC_COLLECTION == "NISAR_L2_GSLC_V1" == gslc_collection({})
    assert param["default"] == f"--collection-shortname={DEFAULT_GSLC_COLLECTION}"
